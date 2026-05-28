module WorkflowEngine.Services.TelemetryService

open System
open System.Collections.Generic
open Microsoft.ApplicationInsights
open Microsoft.ApplicationInsights.DataContracts
open WorkflowEngine.Types.WorkflowTypes

type ITelemetryService =
    abstract member TrackWorkflowStarted: workflowId: string * instanceId: string * stepCount: int -> unit
    abstract member TrackWorkflowCompleted: workflowId: string * instanceId: string * duration: TimeSpan -> unit
    abstract member TrackWorkflowFailed: workflowId: string * instanceId: string * error: string -> unit
    abstract member TrackStepStarted: workflowId: string * instanceId: string * stepId: string * stepName: string -> unit
    abstract member TrackStepCompleted: workflowId: string * instanceId: string * stepId: string * stepName: string * duration: TimeSpan -> unit
    abstract member TrackStepFailed: workflowId: string * instanceId: string * stepId: string * stepName: string * error: string -> unit
    abstract member TrackStepRetrying: workflowId: string * instanceId: string * stepId: string * retryCount: int -> unit
    abstract member TrackCustomEvent: eventName: string * properties: IDictionary<string, string> -> unit
    abstract member TrackMetric: metricName: string * value: float * properties: IDictionary<string, string> -> unit

type TelemetryService(telemetryClient: TelemetryClient) =

    let addWorkflowProps (workflowId: string) (instanceId: string) (dict: Dictionary<string, string>) =
        dict.["WorkflowId"] <- workflowId
        dict.["InstanceId"] <- instanceId
        dict

    interface ITelemetryService with
        member _.TrackWorkflowStarted(workflowId, instanceId, stepCount) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["StepCount"] <- string stepCount
            telemetryClient.TrackEvent("WorkflowStarted", props)

        member _.TrackWorkflowCompleted(workflowId, instanceId, duration) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["DurationMs"] <- string duration.TotalMilliseconds
            telemetryClient.TrackEvent("WorkflowCompleted", props)
            telemetryClient.TrackMetric("WorkflowDuration", duration.TotalMilliseconds, props)

        member _.TrackWorkflowFailed(workflowId, instanceId, error) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            telemetryClient.TrackEvent("WorkflowFailed", props)
            telemetryClient.TrackException(Exception(error), props)

        member _.TrackStepStarted(workflowId, instanceId, stepId, stepName) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["StepId"] <- stepId
            props.["StepName"] <- stepName
            telemetryClient.TrackEvent("StepStarted", props)

        member _.TrackStepCompleted(workflowId, instanceId, stepId, stepName, duration) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["StepId"] <- stepId
            props.["StepName"] <- stepName
            props.["DurationMs"] <- string duration.TotalMilliseconds
            telemetryClient.TrackEvent("StepCompleted", props)
            telemetryClient.TrackMetric("StepDuration", duration.TotalMilliseconds, props)

        member _.TrackStepFailed(workflowId, instanceId, stepId, stepName, error) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["StepId"] <- stepId
            props.["StepName"] <- stepName
            telemetryClient.TrackEvent("StepFailed", props)
            telemetryClient.TrackException(Exception(error), props)

        member _.TrackStepRetrying(workflowId, instanceId, stepId, retryCount) =
            let props = Dictionary<string, string>()
            addWorkflowProps workflowId instanceId props |> ignore
            props.["StepId"] <- stepId
            props.["RetryCount"] <- string retryCount
            telemetryClient.TrackEvent("StepRetrying", props)

        member _.TrackCustomEvent(eventName, properties) =
            telemetryClient.TrackEvent(eventName, properties)

        member _.TrackMetric(metricName, value, properties) =
            telemetryClient.TrackMetric(metricName, value, properties)
