# Mule Lightweight Clustering Connector

This connector offers clustering features to Mule. It works with both CE and EE, however if you have Mule Enterprise Edition, this connector might not be required.

## Motivation

When the ESB becomes part of the core of your architecture, high availability is a must. This means that more than 1 instance will form part of the deployment, if one instance goes down, the other one will carry on with its job.

If Mule is being used to handle synchronous flows only, like HTTP requests, it is enough to have multiple Mule instances deployed next to each other. Each instance is completely independent.

Unfortunately this is not always the case. If you have asynchronous flows with shared resources, for example, the inbound endpoint is FTP, scaling horizontally becomes an issue. If 2 Mule instances are deployed and both are reading from the same FTP location, the same file can be read by both instances, processing the same message twice. Same happens when the flows are kicked by a poller. The 2 Mule instances will be independent, hence each will have its own poller, resulting in the flow being executed on each and every node.

Finally, with independent instances, load cannot be shared between the instances unless using of external load balancers. Data, such as object stores, cannot be shared between the instances too.

All of these shortcomings are the motivation of this connector where we solve all of the above problems.

## Technical

[HazelCast](http://hazelcast.org) is the technology used underneath this connector. When this connector is defined in your Mule application, a HazelCast instance is created which will automatically try to find other instances in the network to cluster with. The instance names have to match to be able to cluster with each other. The basic configuration of this connector looks as follows:

```xml
<lightweight-clustering:config name="LightweightClustering" instanceName="lighweight-clustering-instance" doc:name="LightweightClustering"/>
```

Multiple applications in the same Mule instance can use this connector. In order to avoid all of the applications to share the same cluster, just define a different instance name for each.

## Features

### Cluster Shared Resources

Resources and inbound endpoints that poll, such as File, FTP, SFTP, Poll scope ... can be configured such that only one instance performs the operation. This avoids processing the same message more than once. Configuration to enable or disable this feature is very easy.

```xml
<lightweight-clustering:config name="LightweightClustering" instanceName="lighweight-clustering-instance" clusterSharedResources="true" doc:name="LightweightClustering"/>
```

Once the Mule applications join the cluster, one of the instances will be nominated as the primary instance. That will be the instance that performs the operations. If that instance goes down, another node will be nominated as primary instance and it will take over.

Example, the following flow will only execute on the primary polling instance if **clusterSharedResources** is set to true.
```xml
<flow name="pollingFlow" doc:name="pollingFlow">
   <poll doc:name="Poll">
        <fixed-frequency-scheduler frequency="1000"/>
        <set-payload value="#['Poller is working']" doc:name="Set Payload"/>
    </poll>
    <logger message="#[message.payload]" level="INFO" doc:name="Logger"/>
    <object-to-string-transformer doc:name="Object to String"/>
</flow>
```

### Shared Queues

Load balancing can be achieved using this connector through shared queues. This connector provides 2 queue operations, **enqueue** and **dequeue**. The queues themselves will be on the cluster, so there are 2 side effects of this:

* data will survive on the cluster even if the node producing it fails
* load will be shared amongst the nodes since the data is on the cluster and available to all participating nodes

This is an example flow which starts with a poll, and puts a message a queue called *test.queue*. The message is read on the queue and stored in the file. The file might be written on a different node then the one started the poll due to the shared nature of the queue.

```xml
    <flow name="pollingFlow" doc:name="pollingFlow">
        <poll doc:name="Poll">
            <fixed-frequency-scheduler frequency="1000"/>
            <set-payload value="#['Poller is working']" doc:name="Set Payload"/>
        </poll>
        <logger message="#[message.payload]" level="INFO" doc:name="Logger"/>
        <object-to-string-transformer doc:name="Object to String"/>
        <lightweight-clustering:enqueue config-ref="LightweightClustering" queue="test.queue" doc:name="LightweightClustering test.queue"/>
    </flow>
    
    <flow name="clusteringDequeue" doc:name="clusteringDequeue">
        <lightweight-clustering:dequeue config-ref="LightweightClustering" queue="test.queue" doc:name="LightweightClustering test.queue"/>
        <logger message="Received message from cluster #[message.payload]" level="INFO" doc:name="Logger"/>
        <file:outbound-endpoint path="./items" />
    </flow>
```

### Shared Object Store

Just like shared queue, this connector offers shared object store, with the data stored on the cluster. The data will be available to all nodes, and will only be lost if the whole cluster is shut down. Configuration is very easy. The connector itself is an object store internally, so all that is required is a definition of the object store module, that uses the lightweight clustering connector as its object store.

```xml
<lightweight-clustering:config name="LightweightClustering" instanceName="lighweight-clustering-instance" clusterSharedResources="true" doc:name="LightweightClustering"/>
	
<objectstore:config name="objectStore" objectStore-ref="LightweightClustering" />

    <flow name="objectStore-Store" doc:name="objectStore-Store">
        <objectstore:store key="key1" value-ref="#[payload]" config-ref="objectStore"/>
    </flow>
    
    <flow name="objectStore-Retrieve" doc:name="objectStore-Retrieve">
        <objectstore:retrieve key="key1" config-ref="objectStore"/>
    </flow>
    
    <flow name="objectStore-Contains" doc:name="objectStore-Retrieve">
        <objectstore:contains key="key1" config-ref="objectStore"/>
    </flow>
    
    <flow name="objectStore-Remove" doc:name="objectStore-Remove">
        <objectstore:remove key="key1" config-ref="objectStore"/>
    </flow>
```

All normal operations that can be performed on an object store can be performed on this clustered object store.