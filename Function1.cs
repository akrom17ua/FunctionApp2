using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.WebJobs;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using System;
using System.Threading.Tasks;

public static class DeliveryOrderProcessor
{
    private static readonly CosmosClient cosmosClient =
        new CosmosClient(Environment.GetEnvironmentVariable("CosmosConnection"));

    // Correct DB and container names
    private static readonly Container container =
        cosmosClient.GetContainer("eshop", "deliveryorders");

    [FunctionName("DeliveryOrderProcessor")]
    public static async Task Run(
        [ServiceBusTrigger("order-items-queue", Connection = "ServiceBusConnection")] string orderMessage,
        ILogger log)
    {
        log.LogInformation($"Processing order: {orderMessage}");

        // Deserialize message
        dynamic order = JsonConvert.DeserializeObject(orderMessage);

        // Ensure we have an orderId property (matches partition key `/orderid`)
        if (order.orderid == null)
        {
            log.LogError("Message does not contain orderId!");
            return;
        }

        // Insert into Cosmos DB with partition key
        await container.CreateItemAsync(order, new PartitionKey(order.orderid.ToString()));

        log.LogInformation($"Order {order.orderid} inserted into Cosmos DB.");
    }
}
