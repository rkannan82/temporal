package matching

import (
	"bytes"
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/common/workercommands"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Cap the payload so the poll response has room for the Nexus envelope and token.
const workerCommandBatchPayloadLimit = 1 << 20

// countBatchableWorkerCommands returns zero if the dispatch cannot be batched.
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
	maxCommands      int
	commandsSelected int
	dataBytes        int
	payloadOverhead  int
	payloadMetadata  map[string][]byte
	priority         priorityKey
}

// newWorkerCommandBatchPolicy counts the first dispatch toward the batch limits.
// It returns nil if the poll must send that dispatch on its own.
func newWorkerCommandBatchPolicy(first *internalTask, maxCommands int) pollBatchPolicy {
	if maxCommands <= 1 || first.nexus == nil ||
		first.nexus.workerCommandCount == 0 || first.nexus.workerCommandCount >= maxCommands {
		return nil
	}

	payload := first.nexus.request.GetRequest().GetStartOperation().GetPayload()
	dataBytes := len(payload.GetData())
	return &workerCommandBatchPolicy{
		maxCommands:      maxCommands,
		commandsSelected: first.nexus.workerCommandCount,
		dataBytes:        dataBytes,
		payloadOverhead:  proto.Size(payload) - protowire.SizeBytes(dataBytes),
		payloadMetadata:  payload.GetMetadata(),
		priority:         first.effectivePriority,
	}
}

// canSelectTask checks whether a dispatch fits in the combined worker-command payload.
func (b *workerCommandBatchPolicy) canSelectTask(task *internalTask) bool {
	if task.nexus == nil || task.nexus.workerCommandCount == 0 || task.effectivePriority != b.priority {
		return false
	}
	payload := task.nexus.request.GetRequest().GetStartOperation().GetPayload()
	// The batch adds data bytes and keeps the first dispatch's metadata.
	return task.nexus.workerCommandCount <= b.maxCommands-b.commandsSelected &&
		b.payloadOverhead+protowire.SizeBytes(b.dataBytes+len(payload.GetData())) <= workerCommandBatchPayloadLimit &&
		maps.EqualFunc(b.payloadMetadata, payload.GetMetadata(), bytes.Equal)
}

// recordSelection counts the dispatch and reports whether the batch can take more commands.
func (b *workerCommandBatchPolicy) recordSelection(task *internalTask) bool {
	b.commandsSelected += task.nexus.workerCommandCount
	b.dataBytes += len(task.nexus.request.GetRequest().GetStartOperation().GetPayload().GetData())
	return b.commandsSelected < b.maxCommands
}

// prepareWorkerCommandBatch puts the commands in one poll response and registers
// its reply callback. The batch can receive a reply until the latest dispatch deadline.
func (e *matchingEngineImpl) prepareWorkerCommandBatch(nsID namespace.ID, batch []*internalTask) (string, time.Time, *nexuspb.Request) {
	first := batch[0]
	request := common.CloneProto(first.nexus.request.GetRequest())
	payload := request.GetStartOperation().GetPayload()
	batchDeadline := first.nexus.deadline
	for _, task := range batch[1:] {
		// Appending the protobuf data joins the command lists in order.
		payload.Data = append(payload.Data, task.nexus.request.GetRequest().GetStartOperation().GetPayload().GetData()...)
		batchDeadline = util.MaxTime(batchDeadline, task.nexus.deadline)
	}

	batchID := uuid.NewString()
	batchTraceAttribute := attribute.String(telemetry.WorkerTaskBatchIDKey, tasktoken.NexusWorkerTaskID(nsID.String(), batchID))
	// Tag each dispatch span before its caller starts waiting for the reply.
	for _, task := range batch {
		if task.forwardCtx != nil {
			trace.SpanFromContext(task.forwardCtx).SetAttributes(batchTraceAttribute)
		}
	}

	key := taskResultKey{namespaceID: nsID, taskID: batchID}
	ctx, cancel := context.WithDeadline(context.Background(), batchDeadline)
	e.nexusResults.Set(key, func(result *nexusResult) {
		defer cancel()
		e.deliverWorkerCommandBatchReply(nsID, batch, result)
	})
	context.AfterFunc(ctx, func() { e.nexusResults.Delete(key) })
	return batchID, batchDeadline, request
}

// deliverWorkerCommandBatchReply routes the worker's completion or failure to the original dispatch callers.
func (e *matchingEngineImpl) deliverWorkerCommandBatchReply(nsID namespace.ID, batch []*internalTask, result *nexusResult) {
	received := time.Now()
	var reply workerservicepb.ExecuteCommandsResponse
	var success *nexuspb.StartOperationResponse_Sync
	if result.failedWorkerResponse == nil && result.internalError == nil {
		success = result.successfulWorkerResponse.GetStartOperation().GetSyncSuccess()
		wantResults := 0
		for _, task := range batch {
			wantResults += task.nexus.workerCommandCount
		}
		if err := proto.Unmarshal(success.GetPayload().GetData(), &reply); err != nil || len(reply.GetResults()) != wantResults {
			result = &nexusResult{internalError: serviceerror.NewInternal("invalid worker command batch response")}
		}
	}

	nextResult := 0
	for _, task := range batch {
		firstResult := nextResult
		// Move past this dispatch's results even if its caller timed out.
		nextResult += task.nexus.workerCommandCount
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
			deliver(encodeWorkerCommandReply(success, reply.GetResults()[firstResult:nextResult]))
		}
	}
}

// encodeWorkerCommandReply builds a reply with just the results for one dispatch.
func encodeWorkerCommandReply(success *nexuspb.StartOperationResponse_Sync, results []*workerpb.WorkerCommandResult) *nexusResult {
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
