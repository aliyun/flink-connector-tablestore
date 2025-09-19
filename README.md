# OTS Flink Connector

A Flink 1.20 connector for Tablestore that supports both source and sink operations.

## Features

- **Source Connector**: Read data from OTS tables
- **Sink Connector**: Write data to OTS tables with support for INSERT, UPDATE, DELETE operations
- **Table API Integration**: Full integration with Flink Table API
- **Fat JAR Support**: Can be built as a fat JAR for deployment to Flink clusters

## Build

To build the connector as a fat JAR:

```bash
mvn clean package
```

The generated JAR file will be located at `target/ots-flink-connector-1.0.0.jar`.

## Deployment

Copy the generated JAR file to your Flink cluster's `lib` directory:

```bash
cp target/ots-flink-connector-1.0.0.jar $FLINK_HOME/lib/
```

## Usage

### Creating OTS Source Table

```sql
CREATE TABLE ots_source (
    id BIGINT,
    name STRING,
    age INT,
    created_time TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ots',
    'endpoint' = 'https://your-instance.region.ots.aliyuncs.com',
    'accessid' = 'your-access-key-id',
    'accesskey' = 'your-access-key-secret',
    'instancename' = 'your-instance-name',
    'tablename' = 'your-table-name',
    'tunnelname' = 'your-tunnel-name',
    'skipinvaliddata' = 'true'
);
```

### Creating OTS Sink Table

```sql
CREATE TABLE ots_sink (
    id BIGINT,
    name STRING,
    age INT,
    created_time TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ots',
    'endpoint' = 'https://your-instance.region.ots.aliyuncs.com',
    'accessid' = 'your-access-key-id',
    'accesskey' = 'your-access-key-secret',
    'instancename' = 'your-instance-name',
    'tablename' = 'your-table-name',
);
```

### Data Processing

```sql
-- Read from OTS source and write to OTS sink
INSERT INTO ots_sink
SELECT id, name, age, created_time
FROM ots_source
WHERE age > 18;
```

## Configuration Options

### 通用参数

| 参数 | 说明 | 数据类型 | 是否必填 | 默认值 | 备注                                       |
|------|------|----------|----------|--------|------------------------------------------|
| connector | 表类型 | String | 是 | 无 | 固定值为ots                                  |
| instancename | 实例名 | String | 是 | 无 | 无                                        |
| endpoint | 实例访问地址 | String | 是 | 无 | 通过实例详情页获取                                |
| tablename | 表名 | String | 是 | 无 | 无                                        |
| accessid | 阿里云账号或者RAM用户的AccessKey ID | String | 是 | 无 | 无 |
| accesskey | 阿里云账号或者RAM用户的AccessKey Secret | String | 是 | 无 | 无     |
| connecttimeout | 连接器连接Tablestore的超时时间 | Integer | 否 | 30000 | 单位为毫秒                                    |
| sockettimeout | 连接器连接Tablestore的Socket超时时间 | Integer | 否 | 30000 | 单位为毫秒                                    |
| iothreadcount | IO线程数量 | Integer | 否 | 4 | 无                                        |
| callbackthreadpoolsize | 回调线程池大小 | Integer | 否 | 4 | 无                                        |

### 源表独有参数

| 参数 | 说明 | 数据类型 | 是否必填 | 默认值    | 备注 |
|------|------|----------|----------|--------|------|
| tunnelname | 表格存储数据表的数据通道名称 | String | 是 | 无      | 您需要提前在表格存储产品侧创建好通道名称和对应的通道类型（增量、全量和全量加增量） |
| ignoredelete | 是否忽略DELETE操作类型的实时数据 | Boolean | 否 | false  | true：忽略；false（默认值）：不忽略 |
| skipinvaliddata | 是否忽略脏数据 | Boolean | 否 | false  | true：忽略脏数据；false（默认值）：不忽略脏数据 |
| retrystrategy | 重试策略 | Enum | 否 | TIME   | TIME：在超时时间retryTimeoutMs内持续进行重试；COUNT：在最大重试次数retryCount内持续进行重试 |
| retrycount | 重试次数 | Integer | 否 | 3      | 当retryStrategy设置为COUNT时，可以设置重试次数 |
| retrytimeoutms | 重试的超时时间 | Integer | 否 | 180000 | 当retryStrategy设置为TIME时，可以设置重试的超时时间，单位为毫秒 |
| streamorigincolumnmapping | 原始列名到真实列名的映射 | String | 否 | 无      | 原始列名与真实列名之间，请使用半角冒号（:）隔开；多组映射之间，请使用半角逗号（,）隔开 |
| outputspecificrowtype | 是否透传具体的RowType | Boolean | 否 | false  | false：不透传，所有数据RowType均为INSERT；true：透传，将根据透传的类型相应设置为INSERT、DELETE或UPDATE_AFTER |
| datafetchtimeoutms | 读取表的分区的最大时间开销 | Integer | 否 | 10000  | 单位为毫秒。当表的分区数量较多且同步任务对延迟较为敏感时，可以适当调小此参数，以降低同步延迟 |
| enablerequestcompression | 是否开启数据压缩 | Boolean | 否 | false  | 在读取数据时是否启用数据压缩功能。启用后将节省带宽，但可能会增加CPU负载 |

### 结果表独有参数

| 参数 | 说明 | 数据类型 | 是否必填 | 默认值 | 备注 |
|------|------|----------|----------|--------|------|
| retryintervalms | 重试间隔时间 | Integer | 否 | 1000 | 单位为毫秒 |
| maxretrytimes | 最大重试次数 | Integer | 否 | 10 | 无 |
| valuecolumns | 插入字段的列名 | String | 否 | 无 | 多个字段以半角逗号（,）分割，例如ID或NAME |
| buffersize | 流入多少条数据后开始输出 | Integer | 否 | 5000 | 无 |
| batchwritetimeoutms | 写入超时的时间 | Integer | 否 | 5000 | 单位为毫秒。表示如果缓存中的数据在等待batchWriteTimeoutMs秒后，依然没有达到输出条件，系统会自动输出缓存中的所有数据 |
| batchsize | 一次批量写入的条数 | Integer | 否 | 100 | 最大值为200 |
| ignoredelete | 是否忽略DELETE操作 | Boolean | 否 | false | 无 |
| autoincrementkey | 当结果表中包含主键自增列时，通过该参数指定主键自增列的列名称 | String | 否 | 无 | 当结果表没有主键自增列时，请不要设置此参数 |
| overwritemode | 数据覆盖模式 | Enum | 否 | PUT | PUT：以PUT方式将数据写入到Tablestore表；UPDATE：以UPDATE方式写入到Tablestore表。动态列模式下只支持UPDATE模式 |
| defaulttimestampinmillisecond | 设定写入Tablestore数据的默认时间戳 | Long | 否 | -1 | 如果不指定，则会使用系统当前的毫秒时间戳 |
| dynamiccolumnsink | 是否开启动态列模式 | Boolean | 否 | false | 动态列模式适用于在表定义中无需指定列名，根据作业运行情况动态插入数据列的场景。开启动态列模式时，不支持主键自增列，且参数overwriteMode必须设置为UPDATE |
| checksinktablemeta | 是否检查结果表元数据 | Boolean | 否 | true | 若设置为true，会检查Tablestore表的主键列和此处的建表语句中指定的主键是否一致 |
| enablerequestcompression | 数据写入过程中是否开启数据压缩 | Boolean | 否 | false | 无 |
| maxcolumnscount | 写入下游表的最大列数 | Integer | 否 | 128 | 如果写入的列数超过128，则可能会出现错误：The count of attribute columns exceeds the maximum，此时需要调整该参数 |
| storagetype | 写入结果表的类型 | String | 否 | WIDE_COLUMN | WIDE_COLUMN：结果表是宽表；TIMESERIES：结果表是时序表 |

## Architecture

The connector consists of the following main components:

- **OtsDynamicTableFactory**: Factory for creating source and sink tables
- **OtsDynamicTableSource**: Source implementation for reading from OTS
- **OtsDynamicTableSink**: Sink implementation for writing to OTS
- **OtsSourceFunction**: Core source function for data reading
- **OtsSinkFunction**: Core sink function for data writing
- **OtsConnectorOptions**: Configuration options holder

## Development

### Prerequisites

- Java 8 or higher
- Maven 3.6 or higher
- Flink 1.20.0

### Building from Source

```bash
git clone <repository-url>
cd ots-flink-connector
mvn clean compile
```

### Running Tests

```bash
mvn test
```

## License

This project is licensed under the Apache License 2.0.