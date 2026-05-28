module WorkflowEngine.Types.WorkflowTypes

open Newtonsoft.Json
open System

type StepType =
    | HttpCall
    | BlobRead
    | BlobWrite
    | CosmosRead
    | CosmosWrite
    | SubWorkflow

type ControlType =
    | Sequential
    | Parallel
    | Conditional

type HttpMethod =
    | GET
    | POST
    | PUT
    | DELETE
    | PATCH

type HttpActionConfig = {
    Url: string
    Method: HttpMethod
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Headers: Map<string, string> option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Body: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    TimeoutSeconds: int option
}

type BlobActionConfig = {
    ConnectionStringSetting: string
    ContainerName: string
    BlobName: string
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Data: obj option
}

type CosmosActionConfig = {
    ConnectionStringSetting: string
    DatabaseName: string
    ContainerName: string
    [<JsonProperty(NullValueHandling=NullValueHandling.Ignore)>]
    DocumentId: string option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Query: string option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Document: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    PartitionKey: string option
}

type SubWorkflowConfig = {
    WorkflowId: string
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Input: obj option
}

type StepAction = {
    StepType: StepType
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    HttpConfig: HttpActionConfig option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    BlobConfig: BlobActionConfig option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    CosmosConfig: CosmosActionConfig option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    SubWorkflowConfig: SubWorkflowConfig option
}

type ConditionExpression = {
    Field: string
    Operator: string
    Value: obj
}

type ConditionalBranch = {
    Condition: ConditionExpression
    Steps: WorkflowStep list
}

and WorkflowStep = {
    Id: string
    Name: string
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Action: StepAction option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ControlType: ControlType option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Steps: WorkflowStep list option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ConditionalBranches: ConditionalBranch list option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    DefaultSteps: WorkflowStep list option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryPolicy: RetryPolicy option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ContinueOnError: bool option
}

and RetryPolicy = {
    MaxRetries: int
    RetryIntervalSeconds: int
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    BackoffCoefficient: float option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    MaxRetryIntervalSeconds: int option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryOn: string list option
}

type RetryAttempt = {
    AttemptNumber: int
    AttemptedAt: DateTime
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ErrorMessage: string option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ErrorType: string option
    DelayBeforeNextMs: int option
}

type WorkflowDefinition = {
    Id: string
    Name: string
    Version: string
    Description: string
    Steps: WorkflowStep list
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    InputSchema: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    TimeoutSeconds: int option
    CreatedAt: DateTime
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Tags: Map<string, string> option
}

type StepExecutionStatus =
    | Pending
    | Running
    | Completed
    | Failed
    | Skipped
    | Retrying

type StepExecutionResult = {
    StepId: string
    StepName: string
    Status: StepExecutionStatus
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Output: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Error: string option
    StartedAt: DateTime
    CompletedAt: DateTime option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryCount: int option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryHistory: RetryAttempt list option
}

type WorkflowExecutionStatus =
    | NotStarted
    | Running
    | Completed
    | Failed
    | Suspended
    | Terminated

type WorkflowExecutionState = {
    InstanceId: string
    WorkflowId: string
    WorkflowVersion: string
    Status: WorkflowExecutionStatus
    Input: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    StepResults: StepExecutionResult list option
    StartedAt: DateTime option
    CompletedAt: DateTime option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    CurrentStepIndex: int option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Error: string option
}

type DeployWorkflowRequest = {
    WorkflowDefinition: WorkflowDefinition
}

type StartWorkflowRequest = {
    WorkflowId: string
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Input: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    InstanceIdPrefix: string option
}

type WorkflowStatusResponse = {
    InstanceId: string
    WorkflowId: string
    Status: WorkflowExecutionStatus
    CreatedTime: DateTime option
    LastUpdatedTime: DateTime option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Output: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    CustomStatus: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    StepResults: StepExecutionResult list option
}

type ActivityInput = {
    Step: WorkflowStep
    WorkflowId: string
    InstanceId: string
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    ContextData: Map<string, obj> option
}

type ActivityOutput = {
    StepId: string
    Success: bool
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Result: obj option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    Error: string option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryCount: int option
    [<JsonProperty(NullValueHandling = NullValueHandling.Ignore)>]
    RetryHistory: RetryAttempt list option
}
