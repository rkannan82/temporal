package matching

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/workercommands"
	"go.temporal.io/server/service/matching/fc"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

// Polling takes extra dispatches only when enabled and within both batch limits.
func TestWorkerCommandBatchLimits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		maxCommands   int
		token         string
		forwardedFrom string
		ordinaryQueue bool
		batch         bool
	}{
		{name: "default command limit", maxCommands: 1, token: "token"},
		{name: "forwarded poll", maxCommands: 4, token: "token", forwardedFrom: "child"},
		{name: "normal Nexus queue", maxCommands: 4, token: "token", ordinaryQueue: true},
		{name: "command limit", maxCommands: 3, token: "token"},
		{name: "payload limit", maxCommands: 4, token: strings.Repeat("x", workerCommandBatchPayloadLimit/3)},
		{name: "three requests fit", maxCommands: 6, token: "token", batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req, err := workercommands.NewDispatchRequest("ns", "control", []*workerpb.WorkerCommand{
				cancelCommand(tc.token), cancelCommand(tc.token),
			})
			require.NoError(t, err)
			if tc.ordinaryQueue {
				req.TaskQueue.Kind = enumspb.TASK_QUEUE_KIND_NORMAL
			}
			partition, err := tqid.PartitionFromProto(req.GetTaskQueue(), req.GetNamespaceId(), enumspb.TASK_QUEUE_TYPE_NEXUS)
			require.NoError(t, err)
			matcher := newWorkerCommandTestMatcher(t, partition, tc.maxCommands)
			for _, id := range []string{"first", "second", "third"} {
				task := newInternalNexusTask(id, time.Now().Add(time.Minute), time.Time{}, req)
				task.nexus.workerCommandCount = countBatchableWorkerCommands(req)
				require.Equal(t, 2, task.nexus.workerCommandCount)
				require.NoError(t, matcher.data.EnqueueTaskNoWait(task))
			}

			// Use the real poll path. Tasks are already queued, so the batch can be built immediately.
			metadata := &pollMetadata{forwardedFrom: tc.forwardedFrom}
			matched, err := matcher.Poll(t.Context(), metadata)
			require.NoError(t, err)
			if tc.batch {
				batch := matched.pollBatch
				require.Len(t, batch, 3)
				require.Same(t, matched, batch[0])
				require.Equal(t, 3, matched.dispatchCount())
				require.Zero(t, matcher.data.tasks.Len())
				for _, task := range batch {
					task.finish(nil)
				}
			} else {
				require.Nil(t, matched.pollBatch)
				require.Equal(t, 1, matched.dispatchCount())
				matched.finish(nil)
				require.Equal(t, 2, matcher.data.tasks.Len())

				// The other dispatch must still be available to the next poll.
				next, err := matcher.Poll(t.Context(), metadata)
				require.NoError(t, err)
				require.NotSame(t, matched, next)
				next.finish(nil)
			}
		})
	}
}

// A single dispatch keeps its token. Batched dispatches receive their own results from one worker completion.
func (s *matchingEngineSuite) TestWorkerCommandBatchDispatch() {
	for _, tc := range []struct {
		name          string
		dispatchCount int
		commandCount  int
		expireFirst   bool
		expireBoth    bool
	}{
		{name: "single dispatch keeps its original token", dispatchCount: 1, commandCount: 1},
		{name: "both callers receive their results", dispatchCount: 2, commandCount: 3},
		{name: "first caller times out before the batch reply", dispatchCount: 2, commandCount: 3, expireFirst: true},
		{name: "batch reply arrives after both callers time out", dispatchCount: 2, commandCount: 3, expireFirst: true, expireBoth: true},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				engine := s.matchingEngine
				engine.nexusResults = collection.NewSyncMap[taskResultKey, func(*nexusResult)]()
				engine.outstandingPollers = collection.NewSyncMap[string, context.CancelFunc]()
				engine.shutdownWorkers = cache.New(100, &cache.Options{TTL: 30 * time.Second})
				ns := s.ns.ID()
				notification := &workerpb.WorkerCommand{Type: &workerpb.WorkerCommand_WorkflowHeartbeatNotification{
					WorkflowHeartbeatNotification: &workerpb.WorkflowHeartbeatNotificationCommand{TaskToken: []byte("workflow")},
				}}
				first, err := workercommands.NewDispatchRequest(ns.String(), "batch-test-control", []*workerpb.WorkerCommand{notification})
				require.NoError(t, err)
				second, err := workercommands.NewDispatchRequest(ns.String(), "batch-test-control", []*workerpb.WorkerCommand{
					cancelCommand("activity-a"), cancelCommand("activity-b"),
				})
				require.NoError(t, err)
				partition, err := tqid.PartitionFromProto(first.GetTaskQueue(), ns.String(), enumspb.TASK_QUEUE_TYPE_NEXUS)
				require.NoError(t, err)
				matcher := newWorkerCommandTestMatcher(t, partition, 3)

				pm := NewMocktaskQueuePartitionManager(gomock.NewController(t))
				pm.EXPECT().WaitUntilInitialized(gomock.Any()).Return(nil).AnyTimes()
				pm.EXPECT().Stop(gomock.Any()).AnyTimes()
				pm.EXPECT().LongPollExpirationInterval().Return(time.Minute)
				var originalTaskID string
				pm.EXPECT().DispatchNexusTask(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, id string, req *matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
						if req == first {
							originalTaskID = id
						}
						deadline, _ := ctx.Deadline()
						task := newInternalNexusTask(id, deadline, time.Time{}, req)
						task.nexus.workerCommandCount = countBatchableWorkerCommands(req)
						return matcher.OfferNexusTask(ctx, task)
					}).Times(tc.dispatchCount)
				pm.EXPECT().PollTask(gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, metadata *pollMetadata) (*internalTask, bool, error) {
						task, err := matcher.Poll(ctx, metadata)
						return task, false, err
					})
				engine.partitionsLock.Lock()
				engine.partitions[partition.Key()] = pm
				engine.partitionsLock.Unlock()
				t.Cleanup(func() {
					engine.partitionsLock.Lock()
					delete(engine.partitions, partition.Key())
					engine.partitionsLock.Unlock()
				})

				type dispatchResult struct {
					response *matchingservice.DispatchNexusTaskResponse
					err      error
				}
				dispatch := func(req *matchingservice.DispatchNexusTaskRequest, timeout time.Duration) <-chan dispatchResult {
					result := make(chan dispatchResult, 1)
					go func() {
						ctx, cancel := context.WithTimeout(context.Background(), timeout)
						defer cancel()
						response, err := engine.DispatchNexusTask(ctx, req)
						result <- dispatchResult{response, err}
					}()
					return result
				}
				firstReply := dispatch(first, time.Second)
				synctest.Wait()
				var secondReply <-chan dispatchResult
				if tc.dispatchCount > 1 {
					secondReply = dispatch(second, 5*time.Second)
				}
				synctest.Wait()
				pollCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				poll, err := engine.PollNexusTaskQueue(pollCtx, &matchingservice.PollNexusTaskQueueRequest{
					NamespaceId: ns.String(),
					PollerId:    "batch-test-poller",
					Request:     &workflowservice.PollNexusTaskQueueRequest{Namespace: s.ns.Name().String(), TaskQueue: first.GetTaskQueue()},
				}, metrics.NoopMetricsHandler)
				require.NoError(t, err)
				var commands workerservicepb.ExecuteCommandsRequest
				require.NoError(t, proto.Unmarshal(poll.GetResponse().GetRequest().GetStartOperation().GetPayload().GetData(), &commands))
				require.Len(t, commands.GetCommands(), tc.commandCount)

				whnResult := &workerpb.WorkerCommandResult{Type: &workerpb.WorkerCommandResult_WorkflowHeartbeatNotification{
					WorkflowHeartbeatNotification: &workerpb.WorkflowHeartbeatNotificationResult{
						Outcome: workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_TASK_TOKEN_MISMATCH,
					},
				}}
				cancelResult := &workerpb.WorkerCommandResult{Type: &workerpb.WorkerCommandResult_CancelActivity{
					CancelActivity: &workerpb.CancelActivityResult{},
				}}
				results := make([]*workerpb.WorkerCommandResult, 0, 3)
				for _, command := range commands.GetCommands() {
					if command.GetWorkflowHeartbeatNotification() != nil {
						results = append(results, whnResult)
					} else {
						results = append(results, cancelResult)
					}
				}
				if tc.expireFirst {
					reply := await.Rcv(t, firstReply)
					require.NoError(t, reply.err)
					require.NotNil(t, reply.response.GetRequestTimeout())
				}
				if tc.expireBoth {
					reply := await.Rcv(t, secondReply)
					require.NoError(t, reply.err)
					require.NotNil(t, reply.response.GetRequestTimeout())
					synctest.Wait()
				}

				token, err := engine.tokenSerializer.DeserializeNexusTaskToken(poll.GetResponse().GetTaskToken())
				require.NoError(t, err)
				if tc.dispatchCount == 1 {
					require.Equal(t, originalTaskID, token.GetTaskId())
				} else {
					require.NotEqual(t, originalTaskID, token.GetTaskId())
				}
				workerReply := workerCommandBatchResult(nil, results)
				require.NoError(t, workerReply.internalError)
				_, err = engine.RespondNexusTaskCompleted(pollCtx, &matchingservice.RespondNexusTaskCompletedRequest{
					NamespaceId: ns.String(),
					TaskId:      token.GetTaskId(),
					Request:     &workflowservice.RespondNexusTaskCompletedRequest{Response: workerReply.successfulWorkerResponse},
				}, metrics.NoopMetricsHandler)
				if tc.expireBoth {
					require.ErrorAs(t, err, new(*serviceerror.NotFound))
					return
				}
				require.NoError(t, err)

				checkReply := func(ch <-chan dispatchResult, expected ...*workerpb.WorkerCommandResult) {
					reply := await.Rcv(t, ch)
					require.NoError(t, reply.err)
					var result workerservicepb.ExecuteCommandsResponse
					data := reply.response.GetResponse().GetStartOperation().GetSyncSuccess().GetPayload().GetData()
					require.NoError(t, proto.Unmarshal(data, &result))
					protorequire.ProtoEqual(t, &workerservicepb.ExecuteCommandsResponse{Results: expected}, &result)
				}
				if !tc.expireFirst {
					checkReply(firstReply, whnResult)
				}
				if tc.dispatchCount > 1 {
					checkReply(secondReply, cancelResult, cancelResult)
				}
			})
		})
	}
}

func cancelCommand(token string) *workerpb.WorkerCommand {
	return &workerpb.WorkerCommand{Type: &workerpb.WorkerCommand_CancelActivity{
		CancelActivity: &workerpb.CancelActivityCommand{TaskToken: []byte(token)},
	}}
}

// newWorkerCommandTestMatcher uses the serving matcher with explicit batching settings.
func newWorkerCommandTestMatcher(t *testing.T, partition tqid.Partition, maxCommands int) *priTaskMatcher {
	dc := dynamicconfig.NewNoopCollection()
	config := newTaskQueueConfig(partition.TaskQueue(), NewConfig(dc), "test")
	config.WorkerCommandBatchMaxCommands = func() int { return maxCommands }
	userData := &mockUserDataManager{}
	rateLimits := newRateLimitManager(userData, config, partition.TaskType())
	rateLimits.Start()
	timeSource := clock.NewRealTimeSource()
	readiness := fc.NewReadiness(timeSource, nil, fc.NewReadinessConfig(dc))
	flowControl := newFCManager(partition, userData, rateLimits, readiness, dynamicconfig.GetBoolPropertyFn(false))
	return newPriTaskMatcher(t.Context(), config, partition, nil, nil, nil, log.NewNoopLogger(),
		metrics.NoopMetricsHandler, flowControl, func(syncMatchOutcome) {}, nil, nil, nil)
}
