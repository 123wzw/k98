module WorkflowEngine.Functions.WorkflowApiFunctions

open System
open System.Threading.Tasks
open Microsoft.Azure.Functions.Worker
open Microsoft.Azure.Functions.Worker.Http
open Microsoft.DurableTask
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes
open WorkflowEngine.Services.TelemetryService

type WorkflowApiFunctions(telemetry: ITelemetryService) =

    let createResponse (req: HttpRequestData) (statusCode: System.Net.HttpStatusCode) (body: string) =
        task {
            let response = req.CreateResponse(statusCode)
            response.Headers.Add("Content-Type", "application/json")
            do! response.WriteStringAsync(body)
            return response
        }

    let createErrorResponse (req: HttpRequestData) (statusCode: System.Net.HttpStatusCode) (message: string) =
        task {
            let errorObj = JObject(JProperty("error", message))
            return! createResponse req statusCode (errorObj.ToString())
        }

    [<Function("DeployWorkflow")>]
    member _.DeployWorkflow(
        [<HttpTrigger(AuthorizationLevel.Function, "post", Route = "workflows")>]
        req: HttpRequestData,
        [<DurableClient>] client: DurableClientContext) =
        task {
            let! body = req.ReadAsStringAsync()

            let deployRequest =
                try
                    Some (JsonConvert.DeserializeObject<DeployWorkflowRequest>(body))
                with _ ->
                    None

            match deployRequest with
            | None ->
                return! createErrorResponse req System.Net.HttpStatusCode.BadRequest "Invalid workflow definition"
            | Some request ->
                let definition = request.WorkflowDefinition

                let storeInput = JObject.FromObject(definition)
                let! _ = client.Client.CallActivityAsync<string>(
                    "StoreWorkflowDefinitionActivity",
                    storeInput.ToString())

                telemetry.TrackCustomEvent("WorkflowDeployed",
                    dict [
                        "WorkflowId", definition.Id
                        "WorkflowName", definition.Name
                        "Version", definition.Version
                    ])

                let responseObj = JObject(
                    JProperty("workflowId", definition.Id),
                    JProperty("name", definition.Name),
                    JProperty("version", definition.Version),
                    JProperty("status", "deployed"),
                    JProperty("stepCount", definition.Steps.Length))

                return! createResponse req System.Net.HttpStatusCode.Created (responseObj.ToString())
        }

    [<Function("StartWorkflow")>]
    member _.StartWorkflow(
        [<HttpTrigger(AuthorizationLevel.Function, "post", Route = "workflows/{workflowId}/start")>]
        req: HttpRequestData,
        workflowId: string,
        [<DurableClient>] client: DurableClientContext) =
        task {
            let! body = req.ReadAsStringAsync()

            let startRequest =
                try
                    let sr = JsonConvert.DeserializeObject<StartWorkflowRequest>(body)
                    if sr.WorkflowId <> workflowId then
                        { sr with WorkflowId = workflowId }
                    else sr
                with _ ->
                    { WorkflowId = workflowId; Input = None; InstanceIdPrefix = None }

            let instanceId =
                match startRequest.InstanceIdPrefix with
                | Some prefix -> sprintf "%s-%s" prefix (Guid.NewGuid().ToString("N").[..7])
                | None -> sprintf "wf-%s" (Guid.NewGuid().ToString("N"))

            let orchestratorInput = JsonConvert.SerializeObject(startRequest)

            try
                let! _ = client.Client.ScheduleNewOrchestrationInstanceAsync(
                    "WorkflowOrchestrator",
                    instanceId,
                    orchestratorInput)

                telemetry.TrackCustomEvent("WorkflowStarted",
                    dict [
                        "WorkflowId", workflowId
                        "InstanceId", instanceId
                    ])

                let responseObj = JObject(
                    JProperty("instanceId", instanceId),
                    JProperty("workflowId", workflowId),
                    JProperty("status", "Pending"),
                    JProperty("statusQueryGetUri",
                        sprintf "%s/api/workflows/instances/%s" req.Url.GetLeftPart(UriPartial.Authority) instanceId))

                return! createResponse req System.Net.HttpStatusCode.Accepted (responseObj.ToString())
            with ex ->
                return! createErrorResponse req System.Net.HttpStatusCode.InternalServerError
                    (sprintf "Failed to start workflow: %s" ex.Message)
        }

    [<Function("GetWorkflowStatus")>]
    member _.GetWorkflowStatus(
        [<HttpTrigger(AuthorizationLevel.Function, "get", Route = "workflows/instances/{instanceId}")>]
        req: HttpRequestData,
        instanceId: string,
        [<DurableClient>] client: DurableClientContext) =
        task {
            let! metadata = client.Client.GetInstanceAsync(instanceId)

            match metadata with
            | null ->
                return! createErrorResponse req System.Net.HttpStatusCode.NotFound
                    (sprintf "Workflow instance '%s' not found" instanceId)
            | _ ->
                let stepResults =
                    match metadata.SerializedOutput with
                    | null -> None
                    | output ->
                        try
                            let state = JsonConvert.DeserializeObject<WorkflowExecutionState>(output)
                            state.StepResults
                        with _ ->
                            None

                let statusResponse = {
                    InstanceId = instanceId
                    WorkflowId =
                        match metadata.SerializedInput with
                        | null -> ""
                        | input ->
                            try
                                let sr = JsonConvert.DeserializeObject<StartWorkflowRequest>(input)
                                sr.WorkflowId
                            with _ -> ""
                    Status =
                        match metadata.RuntimeStatus with
                        | OrchestrationRuntimeStatus.Completed -> WorkflowExecutionStatus.Completed
                        | OrchestrationRuntimeStatus.Failed -> WorkflowExecutionStatus.Failed
                        | OrchestrationRuntimeStatus.Running -> WorkflowExecutionStatus.Running
                        | OrchestrationRuntimeStatus.Pending -> WorkflowExecutionStatus.NotStarted
                        | OrchestrationRuntimeStatus.Suspended -> WorkflowExecutionStatus.Suspended
                        | OrchestrationRuntimeStatus.Terminated -> WorkflowExecutionStatus.Terminated
                        | _ -> WorkflowExecutionStatus.NotStarted
                    CreatedTime = Some metadata.CreatedAt
                    LastUpdatedTime = Some metadata.LastUpdatedAt
                    Output =
                        match metadata.SerializedOutput with
                        | null -> None
                        | o -> Some (JObject.Parse(o) :> obj)
                    CustomStatus =
                        match metadata.SerializedCustomStatus with
                        | null -> None
                        | cs -> Some (JObject.Parse(cs) :> obj)
                    StepResults = stepResults
                }

                return! createResponse req System.Net.HttpStatusCode.OK
                    (JsonConvert.SerializeObject(statusResponse, Formatting.Indented))
        }

    [<Function("ListWorkflowInstances")>]
    member _.ListWorkflowInstances(
        [<HttpTrigger(AuthorizationLevel.Function, "get", Route = "workflows/instances")>]
        req: HttpRequestData,
        [<DurableClient>] client: DurableClientContext) =
        task {
            let conditions = OrchestrationQuery()
            let! results = client.Client.ListInstancesAsync(conditions)

            let instances =
                results.DurableOrchestrationState
                |> Seq.map (fun state ->
                    JObject(
                        JProperty("instanceId", state.InstanceId),
                        JProperty("name", state.Name),
                        JProperty("runtimeStatus", state.RuntimeStatus.ToString()),
                        JProperty("createdAt", state.CreatedAt),
                        JProperty("lastUpdatedAt", state.LastUpdatedAt)))
                |> Seq.toArray

            let responseObj = JObject(
                JProperty("instances", JArray(instances)),
                JProperty("count", instances.Length))

            return! createResponse req System.Net.HttpStatusCode.OK (responseObj.ToString())
        }

    [<Function("TerminateWorkflow")>]
    member _.TerminateWorkflow(
        [<HttpTrigger(AuthorizationLevel.Function, "post", Route = "workflows/instances/{instanceId}/terminate")>]
        req: HttpRequestData,
        instanceId: string,
        [<DurableClient>] client: DurableClientContext) =
        task {
            let! body = req.ReadAsStringAsync()

            let reason =
                match String.IsNullOrEmpty(body) with
                | true -> "Terminated by user"
                | false ->
                    try
                        let jObj = JObject.Parse(body)
                        jObj.["reason"]?.ToString() |> Option.ofObj |> Option.defaultValue "Terminated by user"
                    with _ -> "Terminated by user"

            try
                client.Client.TerminateAsync(instanceId, reason) |> ignore

                telemetry.TrackCustomEvent("WorkflowTerminated",
                    dict ["InstanceId", instanceId; "Reason", reason])

                let responseObj = JObject(
                    JProperty("instanceId", instanceId),
                    JProperty("status", "terminated"),
                    JProperty("reason", reason))

                return! createResponse req System.Net.HttpStatusCode.OK (responseObj.ToString())
            with ex ->
                return! createErrorResponse req System.Net.HttpStatusCode.InternalServerError
                    (sprintf "Failed to terminate workflow: %s" ex.Message)
        }

    [<Function("GetWorkflowDefinition")>]
    member _.GetWorkflowDefinition(
        [<HttpTrigger(AuthorizationLevel.Function, "get", Route = "workflows/{workflowId}")>]
        req: HttpRequestData,
        workflowId: string,
        [<DurableClient>] client: DurableClientContext) =
        task {
            try
                let! definition = client.Client.CallActivityAsync<string>(
                    "GetWorkflowDefinitionActivity", workflowId)

                return! createResponse req System.Net.HttpStatusCode.OK definition
            with ex ->
                return! createErrorResponse req System.Net.HttpStatusCode.NotFound
                    (sprintf "Workflow definition '%s' not found" workflowId)
        }
