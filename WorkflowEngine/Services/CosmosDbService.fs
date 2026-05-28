module WorkflowEngine.Services.CosmosDbService

open System
open System.Threading.Tasks
open Microsoft.Azure.Cosmos
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open WorkflowEngine.Types.WorkflowTypes

type ICosmosDbService =
    abstract member ReadAsync: config: CosmosActionConfig -> Task<obj>
    abstract member QueryAsync: config: CosmosActionConfig -> Task<obj>
    abstract member WriteAsync: config: CosmosActionConfig -> Task<obj>

type CosmosDbService() =
    let getCosmosClient (config: CosmosActionConfig) =
        let connStr = Environment.GetEnvironmentVariable(config.ConnectionStringSetting)
        new CosmosClient(connStr)

    let getContainer (config: CosmosActionConfig) =
        let client = getCosmosClient config
        client.GetContainer(config.DatabaseName, config.ContainerName)

    interface ICosmosDbService with
        member _.ReadAsync(config: CosmosActionConfig) =
            task {
                try
                    let container = getContainer config
                    match config.DocumentId, config.PartitionKey with
                    | Some docId, Some pk ->
                        let partitionKey = PartitionKey(pk)
                        let! response = container.ReadItemAsync<JObject>(docId, partitionKey)
                        return response.Resource :> obj
                    | Some docId, None ->
                        let partitionKey = PartitionKey.None
                        let! response = container.ReadItemAsync<JObject>(docId, partitionKey)
                        return response.Resource :> obj
                    | _ ->
                        return raise (ArgumentException("DocumentId is required for Cosmos DB read"))
                with
                | :? CosmosException as ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB read failed: %s" ex.Message, ex))
                | :? ArgumentException -> reraise()
                | ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB read failed: %s" ex.Message, ex))
            }

        member _.QueryAsync(config: CosmosActionConfig) =
            task {
                try
                    let container = getContainer config
                    match config.Query with
                    | Some query ->
                        let queryDefinition = QueryDefinition(query)
                        let! results = container.GetItemQueryIterator<JObject>(queryDefinition)
                            |> FunAsync.toListAsync

                        return JArray(results) :> obj
                    | None ->
                        return raise (ArgumentException("Query is required for Cosmos DB query"))
                with
                | :? CosmosException as ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB query failed: %s" ex.Message, ex))
                | :? ArgumentException -> reraise()
                | ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB query failed: %s" ex.Message, ex))
            }

        member _.WriteAsync(config: CosmosActionConfig) =
            task {
                try
                    let container = getContainer config
                    match config.Document with
                    | Some doc ->
                        let jDoc =
                            match doc with
                            | :? JObject as jo -> jo
                            | _ -> JObject.Parse(JsonConvert.SerializeObject doc)

                        let pk =
                            config.PartitionKey
                            |> Option.map (fun p -> PartitionKey(p))
                            |> Option.defaultValue PartitionKey.None

                        let! response = container.CreateItemAsync(jDoc, pk)
                        return response.Resource :> obj
                    | None ->
                        return raise (ArgumentException("Document is required for Cosmos DB write"))
                with
                | :? CosmosException as ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB write failed: %s" ex.Message, ex))
                | :? ArgumentException -> reraise()
                | ex ->
                    return raise (Exception(
                        sprintf "Cosmos DB write failed: %s" ex.Message, ex))
            }

and private FunAsync =
    static member toToListAsync (iterator: FeedIterator<'T>) = task {
        let results = System.Collections.Generic.List<'T>()
        let mutable hasMore = iterator.HasMoreResults
        while hasMore do
            let! response = iterator.ReadNextAsync()
            results.AddRange(response)
            hasMore <- iterator.HasMoreResults
        return results |> Seq.toList
    }
