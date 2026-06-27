<h1 align="center">How To Run</h1>

#### Run cassandra container
```bash
docker run -d --name cassandra -p 9042:9042 -e CASSANDRA_CLUSTER_NAME=akka-cassandra-cluster cassandra:4.0.3
# if container is already created and stopped
docker start cassandra
```
#### start you application
```bash
sbt clean compile
sbt run
```
if you see following on terminal you application is started
```bash
11:14:40.592 [s0-io-2] DEBUG com.datastax.oss.driver.internal.core.channel.HeartbeatHandler - Connection was inactive for 30 seconds, sending heartbeat
11:14:40.593 [s0-io-2] DEBUG com.datastax.oss.driver.internal.core.channel.InFlightHandler - [s0|control|id: 0xa30ba53e, L:/127.0.0.1:38620 - R:/127.0.0.1:9042] Got last response on in-flight stream id 0, completing and releasing
11:14:40.594 [s0-io-2] DEBUG com.datastax.oss.driver.internal.core.channel.HeartbeatHandler - [id: 0xa30ba53e, L:/127.0.0.1:38620 - R:/127.0.0.1:9042] Heartbeat query succeeded
```
### API Examples

#### Adding a new bank account

```shell
curl -v -X POST http://localhost:8080/bank-accounts\
   -H 'Content-Type: application/json'\
   -d '{"user":"rcardin", "currency":"EUR", "balance": 1000.0}'
```

#### Updating the balance of a bank account

```shell
curl -v -X PUT http://localhost:8080/bank-accounts/5e36bcd7-dd7d-43d6-90f0-de08cd9f551d\
   -H 'Content-Type: application/json'\
   -d '{"currency":"EUR", "amount": 500.0}'
```

#### Retrieving the details of a bank account

```shell
curl -v http://localhost:8080/bank-accounts/36374540-4368-428f-a0b1-fa5a166195b8
```

### Check data in cassandra
docker exec -it cassandra cqlsh 127.0.0.1 9042 (in new tab)
```sql
-- List all keyspaces
DESC KEYSPACES;

-- Use the akka journal keyspace
USE akka;

-- List all tables in the journal
DESC TABLES;

-- Query the messages table (where events are stored)
SELECT * FROM messages;
```