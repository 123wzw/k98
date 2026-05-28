module WorkflowEngine.Program

open System
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Microsoft.ApplicationInsights
open WorkflowEngine.Services.HttpActivityService
open WorkflowEngine.Services.BlobStorageService
open WorkflowEngine.Services.CosmosDbService
open WorkflowEngine.Services.TelemetryService
open WorkflowEngine.Services.WorkflowExecutionService

let buildHost args =
    HostBuilder()
        .ConfigureFunctionsWorkerDefaults()
        .ConfigureServices(fun context services ->
            services
                .AddApplicationInsightsTelemetryWorkerService()
                .ConfigureFunctionsApplicationInsights()
                |> ignore

            services.AddHttpClient("WorkflowHttp") |> ignore

            services.AddSingleton<IHttpActivityService, HttpActivityService>() |> ignore
            services.AddSingleton<IBlobStorageService, BlobStorageService>() |> ignore
            services.AddSingleton<ICosmosDbService, CosmosDbService>() |> ignore

            services.AddSingleton<ITelemetryService>(fun sp ->
                let tc = sp.GetRequiredService<TelemetryClient>()
                TelemetryService(tc) :> ITelemetryService
            ) |> ignore

            services.AddSingleton<IWorkflowExecutionService, WorkflowExecutionService>() |> ignore
        )
        .Build()

[<EntryPoint>]
let main args =
    let host = buildHost args
    host.Run()
    0
