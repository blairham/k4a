# Screenshots

Every view below is rendered by `make screenshots` against `hack/demo`, a
seeded in-process fake cluster: the topics, records, groups, ACLs and brokers
are made up, and nothing in them comes from a real cluster.
See [Development](../README.md#development) for how to re-render them.

## Messages

![Messages: the live tail of a topic, newest first](images/messages.png)

## Topics

![Topics with partitions, replication and message counts](images/topics.png)

## Topic detail

![A topic's partitions, offsets and retention](images/topic-detail.png)

## Message detail

![One message, pretty-printed with its headers](images/message-detail.png)

## Consumer groups

![Consumer groups with state, members and lag](images/groups.png)

## Group detail

![A lagging group's committed offsets per partition](images/group-detail.png)

## Cluster

![The brokers and the controller](images/cluster.png)

## ACLs

![ACL bindings](images/acls.png)

## Help

![Help: every key the view takes](images/help.png)
