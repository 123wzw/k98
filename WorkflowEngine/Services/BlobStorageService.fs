module WorkflowEngine.Services.BlobStorageService

open System
open System.IO
open System.Threading.Tasks
open Azure.Storage.Blobs
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes

type IBlobStorageService =
    abstract member ReadAsync: config: BlobActionConfig -> Task<obj>
    abstract member WriteAsync: config: BlobActionConfig -> Task<obj>

type BlobStorageService() =
    let getBlobClient (config: BlobActionConfig) =
        let connStr = Environment.GetEnvironmentVariable(config.ConnectionStringSetting)
        let serviceClient = BlobServiceClient(connStr)
        let containerClient = serviceClient.GetBlobContainerClient(config.ContainerName)
        containerClient.GetBlobClient(config.BlobName)

    interface IBlobStorageService with
        member _.ReadAsync(config: BlobActionConfig) =
            task {
                try
                    let blobClient = getBlobClient config
                    let! response = blobClient.DownloadContentAsync()

                    let content = response.Value.Content.ToString()
                    let result =
                        try
                            JToken.Parse(content) :> obj
                        with _ ->
                            content :> obj
                    return result
                with ex ->
                    return raise (Exception(
                        sprintf "Blob read failed for %s/%s: %s"
                            config.ContainerName config.BlobName ex.Message, ex))
            }

        member _.WriteAsync(config: BlobActionConfig) =
            task {
                try
                    let blobClient = getBlobClient config
                    let data =
                        match config.Data with
                        | Some d ->
                            match d with
                            | :? string as s -> s
                            | _ -> JsonConvert.SerializeObject(d)
                        | None -> ""

                    use stream = new MemoryStream(Encoding.UTF8.GetBytes data)
                    let! _ = blobClient.UploadAsync(stream, overwrite = true)

                    return JObject(
                        [ JProperty("containerName", config.ContainerName)
                          JProperty("blobName", config.BlobName)
                          JProperty("status", "written") ]) :> obj
                with ex ->
                    return raise (Exception(
                        sprintf "Blob write failed for %s/%s: %s"
                            config.ContainerName config.BlobName ex.Message, ex))
            }
