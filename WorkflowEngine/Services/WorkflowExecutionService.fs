module WorkflowEngine.Services.WorkflowExecutionService

open System
open System.Threading.Tasks
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes
open WorkflowEngine.Services.HttpActivityService
open WorkflowEngine.Services.BlobStorageService
open WorkflowEngine.Services.CosmosDbService
open WorkflowEngine.Services.TelemetryService

type IWorkflowExecutionService =
    abstract member ExecuteStepAsync: step: WorkflowStep * workflowId: string * instanceId: string -> Task<ActivityOutput>

type WorkflowExecutionService(
    httpService: IHttpActivityService,
    blobService: IBlobStorageService,
    cosmosService: ICosmosDbService,
    telemetry: ITelemetryService) =

    let executeHttpAction (config: HttpActionConfig) =
        httpService.ExecuteAsync(config)

    let executeBlobRead (config: BlobActionConfig) =
        blobService.ReadAsync(config)

    let executeBlobWrite (config: BlobActionConfig) =
        blobService.WriteAsync(config)

    let executeCosmosRead (config: CosmosActionConfig) =
        cosmosService.ReadAsync(config)

    let executeCosmosQuery (config: CosmosActionConfig) =
        cosmosService.QueryAsync(config)

    let executeCosmosWrite (config: CosmosActionConfig) =
        cosmosService.WriteAsync(config)

    let executeAction (action: StepAction) =
        task {
            match action.StepType with
            | HttpCall ->
                match action.HttpConfig with
                | Some config -> let! r = executeHttpAction config; return r
                | None -> return raise (InvalidOperationException("HttpConfig is required for HttpCall"))
            | BlobRead ->
                match action.BlobConfig with
                | Some config -> let! r = executeBlobRead config; return r
                | None -> return raise (InvalidOperationException("BlobConfig is required for BlobRead"))
            | BlobWrite ->
                match action.BlobConfig with
                | Some config -> let! r = executeBlobWrite config; return r
                | None -> return raise (InvalidOperationException("BlobConfig is required for BlobWrite"))
            | CosmosRead ->
                match action.CosmosConfig with
                | Some config ->
                    match config.Query with
                    | Some _ -> let! r = executeCosmosQuery config; return r
                    | None -> let! r = executeCosmosRead config; return r
                | None -> return raise (InvalidOperationException("CosmosConfig is required for CosmosRead"))
            | CosmosWrite ->
                match action.CosmosConfig with
                | Some config -> let! r = executeCosmosWrite config; return r
                | None -> return raise (InvalidOperationException("CosmosConfig is required for CosmosWrite"))
            | SubWorkflow ->
                return JObject(JProperty("status", "SubWorkflow execution must be handled by orchestrator")) :> obj
        }

    let evaluateCondition (condition: ConditionExpression) (contextData: Map<string, obj> option) =
        let getValue (fieldPath: string) =
            contextData
            |> Option.bind (fun ctx ->
                match ctx.TryGetValue(fieldPath) with
                | true, v -> Some v
                | false, _ -> None)
            |> Option.defaultValue null

        let fieldVal = getValue condition.Field
        let compareVal = condition.Value

        let fieldStr =
            match fieldVal with
            | :? JValue as jv -> jv.ToString()
            | null -> null
            | _ -> fieldVal.ToString()

        let compareStr =
            match compareVal with
            | :? JValue as jv -> jv.ToString()
            | null -> null
            | _ -> compareVal.ToString()

        match condition.Operator with
        | "eq" -> fieldStr = compareStr
        | "neq" -> fieldStr <> compareStr
        | "gt" ->
            match Double.TryParse fieldStr, Double.TryParse compareStr with
            | (true, f), (true, c) -> f > c
            | _ -> false
        | "gte" ->
            match Double.TryParse fieldStr, Double.TryParse compareStr with
            | (true, f), (true, c) -> f >= c
            | _ -> false
        | "lt" ->
            match Double.TryParse fieldStr, Double.TryParse compareStr with
            | (true, f), (true, c) -> f < c
            | _ -> false
        | "lte" ->
            match Double.TryParse fieldStr, Double.TryParse compareStr with
            | (true, f), (true, c) -> f <= c
            | _ -> false
        | "contains" ->
            match fieldStr, compareStr with
            | null, _ | _, null -> false
            | f, c -> f.Contains(c)
        | "exists" -> fieldVal <> null
        | _ -> false

    member _.EvaluateCondition(condition: ConditionExpression, contextData) =
        evaluateCondition condition contextData

    interface IWorkflowExecutionService with
        member _.ExecuteStepAsync(step, workflowId, instanceId) =
            task {
                let stopwatch = Diagnostics.Stopwatch.StartNew()
                telemetry.TrackStepStarted(workflowId, instanceId, step.Id, step.Name)

                try
                    match step.Action with
                    | Some action ->
                        let! result = executeAction action
                        stopwatch.Stop()
                        telemetry.TrackStepCompleted(workflowId, instanceId, step.Id, step.Name, stopwatch.Elapsed)
                        return {
                            StepId = step.Id
                            Success = true
                            Result = result
                            Error = None
                        }
                    | None ->
                        stopwatch.Stop()
                        telemetry.TrackStepCompleted(workflowId, instanceId, step.Id, step.Name, stopwatch.Elapsed)
                        return {
                            StepId = step.Id
                            Success = true
                            Result = JObject(JProperty("status", "no_action")) :> obj
                            Error = None
                        }
                with ex ->
                    stopwatch.Stop()
                    telemetry.TrackStepFailed(workflowId, instanceId, step.Id, step.Name, ex.Message)
                    return {
                        StepId = step.Id
                        Success = false
                        Result = None
                        Error = Some ex.Message
                    }
            }
