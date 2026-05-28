module WorkflowEngine.Services.HttpActivityService

open System
open System.Net.Http
open System.Text
open System.Threading
open System.Threading.Tasks
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes

type IHttpActivityService =
    abstract member ExecuteAsync: config: HttpActionConfig -> Task<obj>

type HttpActivityService(httpClientFactory: IHttpClientFactory) =
    let serializeBody (body: obj) =
        match body with
        | :? string as s -> s
        | :? JToken as jt -> jt.ToString()
        | _ -> JsonConvert.SerializeObject(body)

    let buildRequest (config: HttpActionConfig) =
        let method = match config.Method with
                     | GET -> HttpMethod.Get
                     | POST -> HttpMethod.Post
                     | PUT -> HttpMethod.Put
                     | DELETE -> HttpMethod.Delete
                     | PATCH -> HttpMethod.Patch

        let request = new HttpRequestMessage(method, config.Url)

        config.Headers
        |> Option.iter (fun headers ->
            headers |> Map.iter (fun k v -> request.Headers.Add(k, v)))

        match config.Body with
        | Some body ->
            let content = new StringContent(serializeBody body, Encoding.UTF8, "application/json")
            request.Content <- content
        | None -> ()

        request

    interface IHttpActivityService with
        member _.ExecuteAsync(config: HttpActionConfig) =
            task {
                let client = httpClientFactory.CreateClient("WorkflowHttp")
                let timeout = config.TimeoutSeconds |> Option.defaultValue 100
                client.Timeout <- TimeSpan.FromSeconds(float timeout)

                let! ct = Task.FromResult(CancellationToken.None)
                use request = buildRequest config

                try
                    let! response = client.SendAsync(request, ct)
                    let! responseBody = response.Content.ReadAsStringAsync()

                    if response.IsSuccessStatusCode then
                        let result =
                            try
                                JToken.Parse(responseBody) :> obj
                            with _ ->
                                responseBody :> obj
                        return result
                    else
                        return raise (HttpRequestException(
                            sprintf "HTTP %d: %s" (int response.StatusCode) responseBody))
                with
                | :? HttpRequestException -> reraise()
                | ex -> return raise (HttpRequestException(
                    sprintf "HTTP request failed: %s" ex.Message, ex))
            }
