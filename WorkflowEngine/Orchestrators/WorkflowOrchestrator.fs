module WorkflowEngine.Orchestrators.WorkflowOrchestrator

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Azure.Functions.Worker
open Microsoft.DurableTask
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes

type BranchKind =
    | ActivityBranch of step: WorkflowStep
    | SubOrchestratorBranch of step: WorkflowStep

type BranchExecutionResult = {
    StepResults: StepExecutionResult list
    ContextData: Map<string, obj>
}

type BranchOrchestratorInput = {
    Steps: WorkflowStep list
    WorkflowId: string
    InstanceId: string
    ContextData: Map<string, obj>
}

type StepWithRetryInput = {
    Step: WorkflowStep
    Input: string
    WorkflowId: string
    InstanceId: string
}

let private mergeContext (target: Map<string, obj>) (source: Map<string, obj>) =
    source |> Map.fold (fun acc k v -> acc.Add(k, v)) target

type WorkflowOrchestrator() =

    let calculateExponentialBackoff
        (attempt: int)
        (baseIntervalSeconds: int)
        (backoffCoefficient: float)
        (maxIntervalSeconds: int) =
        let rawDelay = float baseIntervalSeconds * (backoffCoefficient ** float (attempt - 1))
        let cappedDelay = min rawDelay (float maxIntervalSeconds)
        TimeSpan.FromSeconds(cappedDelay)

    let rec executeActivityWithRetry
        (context: TaskOrchestrationContext)
        (step: WorkflowStep)
        (input: string)
        (attempt: int)
        (retryHistory: RetryAttempt list)
        (retryPolicy: RetryPolicy option) =
        task {
            let now = context.CurrentUtcDateTime

            try
                let! activityResult = context.CallActivityAsync<string>("ExecuteStepActivity", input)
                let output = JsonConvert.DeserializeObject<ActivityOutput>(activityResult)

                if output.Success then
                    let finalRetryCount =
                        if attempt > 1 then Some (attempt - 1) else None
                    return {
                        output with
                            RetryCount = finalRetryCount
                            RetryHistory = if retryHistory.IsEmpty then None else Some retryHistory
                    }
                else
                    match retryPolicy with
                    | Some rp when attempt <= rp.MaxRetries ->
                        let backoffCoefficient = rp.BackoffCoefficient |> Option.defaultValue 2.0
                        let maxInterval = rp.MaxRetryIntervalSeconds |> Option.defaultValue 300
                        let delay = calculateExponentialBackoff attempt rp.RetryIntervalSeconds backoffCoefficient maxInterval

                        let retryAttempt = {
                            AttemptNumber = attempt
                            AttemptedAt = now
                            ErrorMessage = output.Error
                            ErrorType = Some "ApplicationError"
                            DelayBeforeNextMs = Some (int delay.TotalMilliseconds)
                        }

                        let! _ = context.CreateTimer(delay, CancellationToken.None)
                        return! executeActivityWithRetry
                            context step input (attempt + 1) (retryAttempt :: retryHistory) (Some rp)
                    | _ ->
                        return {
                            output with
                                RetryCount = Some (attempt - 1)
                                RetryHistory = Some (retryHistory |> List.rev)
                        }
            with
            | :? TaskFailedException as ex ->
                match retryPolicy with
                | Some rp when attempt <= rp.MaxRetries ->
                    let backoffCoefficient = rp.BackoffCoefficient |> Option.defaultValue 2.0
                    let maxInterval = rp.MaxRetryIntervalSeconds |> Option.defaultValue 300
                    let delay = calculateExponentialBackoff attempt rp.RetryIntervalSeconds backoffCoefficient maxInterval

                    let retryAttempt = {
                        AttemptNumber = attempt
                        AttemptedAt = now
                        ErrorMessage = Some ex.Message
                        ErrorType = Some ex.GetType().Name
                        DelayBeforeNextMs = Some (int delay.TotalMilliseconds)
                    }

                    let! _ = context.CreateTimer(delay, CancellationToken.None)
                    return! executeActivityWithRetry
                        context step input (attempt + 1) (retryAttempt :: retryHistory) (Some rp)
                | _ ->
                    let error = {
                        AttemptNumber = attempt
                        AttemptedAt = now
                        ErrorMessage = Some ex.Message
                        ErrorType = Some ex.GetType().Name
                        DelayBeforeNextMs = None
                    }
                    return {
                        StepId = step.Id
                        Success = false
                        Result = None
                        Error = Some ex.Message
                        RetryCount = Some (attempt - 1)
                        RetryHistory = Some ((error :: retryHistory) |> List.rev)
                    }
        }

    let serializeInput (step: WorkflowStep) (workflowId: string) (instanceId: string) (contextData: Map<string, obj>) =
        JsonConvert.SerializeObject({
            Step = step
            WorkflowId = workflowId
            InstanceId = instanceId
            ContextData = if contextData.IsEmpty then None else Some contextData
        })

    let rec executeSteps
        (context: TaskOrchestrationContext)
        (steps: WorkflowStep list)
        (workflowId: string)
        (instanceId: string)
        (initialContextData: Map<string, obj>)
        = task {
            let mutable results = []
            let mutable failed = false
            let mutable currentContext = initialContextData

            for step in steps do
                if failed && step.ContinueOnError <> Some true then
                    results <- results @ [{
                        StepId = step.Id
                        StepName = step.Name
                        Status = Skipped
                        Output = None
                        Error = None
                        StartedAt = context.CurrentUtcDateTime
                        CompletedAt = None
                        RetryCount = None
                    }]
                else
                    let startTime = context.CurrentUtcDateTime

                    match step.ControlType with
                    | Some Sequential | None ->
                        match step.Action with
                        | Some _ ->
                            let input = serializeInput step workflowId instanceId currentContext
                            let! output = executeActivityWithRetry context step input 1 [] step.RetryPolicy

                            if output.Success then
                                (match output.Result with
                                 | Some r -> currentContext <- currentContext.Add(step.Id, r)
                                 | None -> ())

                                results <- results @ [{
                                    StepId = step.Id
                                    StepName = step.Name
                                    Status = Completed
                                    Output = output.Result
                                    Error = None
                                    StartedAt = startTime
                                    CompletedAt = Some context.CurrentUtcDateTime
                                    RetryCount = output.RetryCount
                                    RetryHistory = output.RetryHistory
                                }]
                            else
                                let continueOnError = step.ContinueOnError |> Option.defaultValue false
                                results <- results @ [{
                                    StepId = step.Id
                                    StepName = step.Name
                                    Status = if continueOnError then Completed else Failed
                                    Output = None
                                    Error = output.Error
                                    StartedAt = startTime
                                    CompletedAt = Some context.CurrentUtcDateTime
                                    RetryCount = output.RetryCount
                                    RetryHistory = output.RetryHistory
                                }]
                                if not continueOnError then failed <- true

                        | None ->
                            match step.Steps with
                            | Some innerSteps ->
                                let! innerResult = executeSteps context innerSteps workflowId instanceId currentContext
                                results <- results @ innerResult.StepResults
                                currentContext <- mergeContext currentContext innerResult.ContextData
                            | None -> ()

                    | Some Parallel ->
                        match step.Steps with
                        | Some parallelSteps ->
                            let indexedBranches =
                                parallelSteps
                                |> List.mapi (fun idx branchStep ->
                                    match branchStep.ControlType, branchStep.Action, branchStep.Steps with
                                    | Some ct, _, Some innerSteps
                                    | None, None, Some innerSteps ->
                                        let branchInput = {
                                            Steps = innerSteps
                                            WorkflowId = workflowId
                                            InstanceId = instanceId
                                            ContextData = currentContext
                                        }
                                        (idx, SubOrchestratorBranch branchStep,
                                         context.CallSubOrchestratorAsync<string>(
                                            "BranchOrchestrator",
                                            sprintf "%s-%s-%d" instanceId branchStep.Id idx,
                                            JsonConvert.SerializeObject(branchInput)))
                                    | _, Some _, _ ->
                                        let input = serializeInput branchStep workflowId instanceId currentContext
                                        let wrappedInput = {
                                            Step = branchStep
                                            Input = input
                                            WorkflowId = workflowId
                                            InstanceId = instanceId
                                        }
                                        (idx, ActivityBranch branchStep,
                                         context.CallSubOrchestratorAsync<string>(
                                            "StepWithRetryOrchestrator",
                                            sprintf "%s-%s-step" instanceId branchStep.Id,
                                            JsonConvert.SerializeObject(wrappedInput)))
                                    | _, None, None ->
                                        (idx, ActivityBranch branchStep,
                                         Task.FromResult("") :> Task<string>))

                            let branchKinds = indexedBranches |> List.map (fun (_, k, _) -> k)
                            let branchTaskList = indexedBranches |> List.map (fun (_, _, t) -> t)

                            let! branchRawResults = Task.WhenAll(branchTaskList |> List.toArray)

                            for i in 0 .. (branchRawResults.Length - 1) do
                                let rawResult = branchRawResults.[i]
                                let branchKind = branchKinds |> List.item i

                                match String.IsNullOrEmpty rawResult with
                                | true -> ()
                                | false ->
                                    match branchKind with
                                    | ActivityBranch branchStep ->
                                        try
                                            let output = JsonConvert.DeserializeObject<ActivityOutput>(rawResult)
                                            let status = if output.Success then Completed else Failed

                                            (match output.Result with
                                             | Some r -> currentContext <- currentContext.Add(branchStep.Id, r)
                                             | None -> ())

                                            results <- results @ [{
                                                StepId = branchStep.Id
                                                StepName = branchStep.Name
                                                Status = status
                                                Output = output.Result
                                                Error = output.Error
                                                StartedAt = startTime
                                                CompletedAt = Some context.CurrentUtcDateTime
                                                RetryCount = output.RetryCount
                                                RetryHistory = output.RetryHistory
                                            }]

                                            if not output.Success then
                                                let continueOnError = step.ContinueOnError |> Option.defaultValue false
                                                if not continueOnError then failed <- true
                                        with _ -> ()
                                    | SubOrchestratorBranch branchStep ->
                                        try
                                            let branchResult = JsonConvert.DeserializeObject<BranchExecutionResult>(rawResult)
                                            results <- results @ branchResult.StepResults
                                            currentContext <- mergeContext currentContext branchResult.ContextData

                                            let hasFailure = branchResult.StepResults |> List.exists (fun r -> r.Status = Failed)
                                            if hasFailure then
                                                let continueOnError = step.ContinueOnError |> Option.defaultValue false
                                                if not continueOnError then failed <- true
                                        with _ -> ()

                        | None -> ()

                    | Some Conditional ->
                        match step.ConditionalBranches with
                        | Some branches ->
                            let mutable branchTaken = false
                            for branch in branches do
                                if not branchTaken then
                                    let conditionInput = JObject(
                                        JProperty("Condition", JObject.FromObject(branch.Condition)),
                                        JProperty("ContextData",
                                            if currentContext.IsEmpty then null
                                            else JObject.FromObject(currentContext)))
                                    let! evalResult = context.CallActivityAsync<obj>(
                                        "EvaluateConditionActivity",
                                        conditionInput.ToString())
                                    let evalJObj = JObject.Parse(evalResult.ToString())
                                    let conditionMet = evalJObj.["result"].Value<bool>()

                                    if conditionMet then
                                        branchTaken <- true
                                        let! branchResult = executeSteps context branch.Steps workflowId instanceId currentContext
                                        results <- results @ branchResult.StepResults
                                        currentContext <- mergeContext currentContext branchResult.ContextData

                            if not branchTaken then
                                match step.DefaultSteps with
                                | Some defaultSteps ->
                                    let! defaultResult = executeSteps context defaultSteps workflowId instanceId currentContext
                                    results <- results @ defaultResult.StepResults
                                    currentContext <- mergeContext currentContext defaultResult.ContextData
                                | None -> ()
                        | None -> ()

            return { StepResults = results; ContextData = currentContext }
        }

    [<Function("WorkflowOrchestrator")>]
    member _.RunOrchestrator([<OrchestrationTrigger>] context: TaskOrchestrationContext) =
        task {
            let input = context.GetInput<string>()
            let request = JsonConvert.DeserializeObject<StartWorkflowRequest>(input)

            let! defResult = context.CallActivityAsync<string>("GetWorkflowDefinitionActivity", request.WorkflowId)
            let definition = JsonConvert.DeserializeObject<WorkflowDefinition>(defResult.ToString())
            let instanceId = context.InstanceId

            let startTime = context.CurrentUtcDateTime

            let initialContext =
                match request.Input with
                | Some i ->
                    try
                        let jObj = JObject.FromObject(i)
                        jObj.Properties()
                        |> Seq.fold (fun (acc: Map<string, obj>) (p: JProperty) ->
                            acc.Add(p.Name, p.Value :> obj)) Map.empty
                    with _ -> Map.empty
                | None -> Map.empty

            let! executionResult = executeSteps context definition.Steps definition.Id instanceId initialContext

            let hasFailures = executionResult.StepResults |> List.exists (fun r -> r.Status = Failed)
            let finalStatus = if hasFailures then WorkflowExecutionStatus.Failed else WorkflowExecutionStatus.Completed

            let executionState = {
                InstanceId = instanceId
                WorkflowId = definition.Id
                WorkflowVersion = definition.Version
                Status = finalStatus
                Input = request.Input
                StepResults = Some executionResult.StepResults
                StartedAt = Some startTime
                CompletedAt = Some context.CurrentUtcDateTime
                CurrentStepIndex = None
                Error = executionResult.StepResults
                        |> List.tryFind (fun r -> r.Status = Failed)
                        |> Option.bind (fun r -> r.Error)
            }

            return JsonConvert.SerializeObject(executionState)
        }

    [<Function("BranchOrchestrator")>]
    member _.BranchOrchestrator([<OrchestrationTrigger>] context: TaskOrchestrationContext) =
        task {
            let input = context.GetInput<string>()
            let branchInput = JsonConvert.DeserializeObject<BranchOrchestratorInput>(input)
            let! result = executeSteps context branchInput.Steps branchInput.WorkflowId branchInput.InstanceId branchInput.ContextData
            return JsonConvert.SerializeObject(result)
        }

    [<Function("StepWithRetryOrchestrator")>]
    member _.StepWithRetryOrchestrator([<OrchestrationTrigger>] context: TaskOrchestrationContext) =
        task {
            let input = context.GetInput<string>()
            let stepInput = JsonConvert.DeserializeObject<StepWithRetryInput>(input)
            let! result = executeActivityWithRetry context stepInput.Step stepInput.Input 1 [] stepInput.Step.RetryPolicy
            return JsonConvert.SerializeObject(result)
        }
