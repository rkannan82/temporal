package matching

import (
	"bytes"
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/common/workercommands"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Leave room in the poll response for the Nexus envelope and task token.
const workerCommandBatchPayloadLimit = 1 << 20

// Only combine the standard worker-command envelope. Requests with extra request
// fields can still use the regular dispatch path.
func countBatchableWorkerCommands(dispatch *matchingservice.DispatchNexusTaskRequest) int {
	request := dispatch.GetRequest()
	start := request.GetStartOperation()
	payload := start.GetPayload()
	if start.GetService() != workercommands.ServiceName || start.GetOperation() != workercommands.OperationName ||
		dispatch.GetForwardInfo() != nil || proto.Size(payload) > workerCommandBatchPayloadLimit ||
		!proto.Equal(request, &nexuspb.Request{
			Variant: &nexuspb.Request_StartOperation{StartOperation: &nexuspb.StartOperationRequest{
				Service: workercommands.ServiceName, Operation: workercommands.OperationName, Payload: payload,
			}},
		}) {
		return 0
	}
	var commands workerservicepb.ExecuteCommandsRequest
	if err := proto.Unmarshal(payload.GetData(), &commands); err != nil || len(commands.ProtoReflect().GetUnknown()) > 0 {
		return 0
	}
	return len(commands.GetCommands())
}

type workerCommandBatchPolicy struct {
	maxCommands     int
	commandCount    int
	dataSize        int
	payloadOverhead int
	metadata        map[string][]byte
	priority        priorityKey
}

// newWorkerCommandBatchPolicy counts the first dispatch against the limits for one
// ExecuteCommands response. It returns nil if the first dispatch must go on its own.
func newWorkerCommandBatchPolicy(first *internalTask, maxCommands int) pollBatchPolicy {
	if maxCommands <= 1 || first.nexus == nil ||
		first.nexus.workerCommandCount == 0 || first.nexus.workerCommandCount >= maxCommands {
		return nil
	}

	payload := first.nexus.request.GetRequest().GetStartOperation().GetPayload()
	dataSize := len(payload.GetData())
	return &workerCommandBatchPolicy{
		maxCommands:     maxCommands,
		commandCount:    first.nexus.workerCommandCount,
		dataSize:        dataSize,
		payloadOverhead: proto.Size(payload) - protowire.SizeBytes(dataSize),
		metadata:        payload.GetMetadata(),
		priority:        first.effectivePriority,
	}
}

// canSelectTask checks whether a dispatch fits in the combined worker-command payload.
func (b *workerCommandBatchPolicy) canSelectTask(task *internalTask) bool {
	if task.nexus == nil || task.nexus.workerCommandCount == 0 || task.effectivePriority != b.priority {
		return false
	}
	payload := task.nexus.request.GetRequest().GetStartOperation().GetPayload()
	// Only the encoded data grows. The combined payload keeps the first task's metadata.
	return task.nexus.workerCommandCount <= b.maxCommands-b.commandCount &&
		b.payloadOverhead+protowire.SizeBytes(b.dataSize+len(payload.GetData())) <= workerCommandBatchPayloadLimit &&
		maps.EqualFunc(b.metadata, payload.GetMetadata(), bytes.Equal)
}

// recordSelection counts a matched dispatch and reports whether any command slots remain.
func (b *workerCommandBatchPolicy) recordSelection(task *internalTask) bool {
	b.commandCount += task.nexus.workerCommandCount
	b.dataSize += len(task.nexus.request.GetRequest().GetStartOperation().GetPayload().GetData())
	return b.commandCount < b.maxCommands
}

// prepareWorkerCommandBatch combines the matched tasks and registers their shared reply entry.
// The entry lives until the latest member deadline so an earlier timeout does not remove it.
func (e *matchingEngineImpl) prepareWorkerCommandBatch(nsID namespace.ID, batch []*internalTask) (string, time.Time, *nexuspb.Request) {
	first := batch[0]
	request := common.CloneProto(first.nexus.request.GetRequest())
	payload := request.GetStartOperation().GetPayload()
	deadline := first.nexus.deadline
	for _, task := range batch[1:] {
		// Appending the encoded requests merges their repeated commands fields in order.
		payload.Data = append(payload.Data, task.nexus.request.GetRequest().GetStartOperation().GetPayload().GetData()...)
		deadline = util.MaxTime(deadline, task.nexus.deadline)
	}

	batchID := uuid.NewString()
	key := taskResultKey{namespaceID: nsID, taskID: batchID}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	e.nexusResults.Set(key, func(result *nexusResult) {
		defer cancel()
		e.deliverWorkerCommandBatchReply(nsID, batch, result)
	})
	context.AfterFunc(ctx, func() { e.nexusResults.Delete(key) })
	return batchID, deadline, request
}

// deliverWorkerCommandBatchReply routes the worker's completion or failure to the original dispatch callers.
func (e *matchingEngineImpl) deliverWorkerCommandBatchReply(nsID namespace.ID, batch []*internalTask, result *nexusResult) {
	received := time.Now()
	var reply workerservicepb.ExecuteCommandsResponse
	var success *nexuspb.StartOperationResponse_Sync
	if result.failedWorkerResponse == nil && result.internalError == nil {
		success = result.successfulWorkerResponse.GetStartOperation().GetSyncSuccess()
		count := 0
		for _, task := range batch {
			count += task.nexus.workerCommandCount
		}
		if err := proto.Unmarshal(success.GetPayload().GetData(), &reply); err != nil || len(reply.GetResults()) != count {
			result = &nexusResult{internalError: serviceerror.NewInternal("invalid worker command batch response")}
		}
	}

	start := 0
	for _, task := range batch {
		end := start + task.nexus.workerCommandCount
		offset := start
		// Expired dispatches still occupy their original positions in the worker's reply.
		start = end
		if !received.Before(task.nexus.deadline) {
			continue
		}
		key := taskResultKey{namespaceID: nsID, taskID: task.nexus.taskID}
		deliver, ok := e.nexusResults.Pop(key)
		if !ok {
			continue
		}
		if result.failedWorkerResponse != nil || result.internalError != nil {
			deliver(result)
		} else {
			deliver(workerCommandBatchResult(success, reply.GetResults()[offset:end]))
		}
	}
}

func workerCommandBatchResult(success *nexuspb.StartOperationResponse_Sync, results []*workerpb.WorkerCommandResult) *nexusResult {
	data, err := proto.Marshal(&workerservicepb.ExecuteCommandsResponse{Results: results})
	if err != nil {
		return &nexusResult{internalError: serviceerror.NewInternal("could not encode worker command response")}
	}
	return &nexusResult{successfulWorkerResponse: &nexuspb.Response{
		Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{
				Payload: &commonpb.Payload{Data: data, Metadata: success.GetPayload().GetMetadata()},
				Links:   success.GetLinks(),
			}},
		}},
	}}
}
