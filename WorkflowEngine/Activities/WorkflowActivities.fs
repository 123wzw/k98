module WorkflowEngine.Activities.WorkflowActivities

open System
open System.Threading.Tasks
open Microsoft.Azure.Functions.Worker
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes
open WorkflowEngine.Services.HttpActivityService
open WorkflowEngine.Services.BlobStorageService
open WorkflowEngine.Services.CosmosDbService
open WorkflowEngine.Services.WorkflowExecutionService
open WorkflowEngine.Services.TelemetryService

type WorkflowActivities(
    httpService: IHttpActivityService,
    blobService: IBlobStorageService,
    cosmosService: ICosmosDbService,
    telemetry: ITelemetryService) =

    let executionService = WorkflowExecutionService(httpService, blobService, cosmosService, telemetry)

    [<Function("ExecuteStepActivity")>]
    member _.ExecuteStepActivity([<ActivityTrigger>] input: ActivityInput) =
        task {
            let! result = (executionService :> IWorkflowExecutionService)
                             .ExecuteStepAsync(input.Step, input.WorkflowId, input.InstanceId)
            return JsonConvert.SerializeObject(result)
        }

    [<Function("EvaluateConditionActivity")>]
    member _.EvaluateConditionActivity([<ActivityTrigger>] input: JObject) =
        task {
            let condition = input.["Condition"].ToObject<ConditionExpression>()
            let contextData =
                match input.["ContextData"] with
                | null -> None
                | cd ->
                    let map = cd.ToObject<Map<string, obj>>()
                    Some map

            let result = executionService.EvaluateCondition(condition, contextData)
            return JObject(JProperty("result", result)) :> obj
        }

    [<Function("StoreWorkflowDefinitionActivity")>]
    member _.StoreWorkflowDefinitionActivity([<ActivityTrigger>] input: JObject) =
        task {
            let definition = input.ToObject<WorkflowDefinition>()
            return JsonConvert.SerializeObject(definition) :> obj
        }

    [<Function("GetWorkflowDefinitionActivity")>]
    member _.GetWorkflowDefinitionActivity([<ActivityTrigger>] workflowId: string) =
        task {
            return sprintf "Workflow definition for %s would be loaded from Cosmos DB" workflowId :> obj
        }
