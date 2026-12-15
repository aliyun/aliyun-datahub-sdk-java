# DataHub 基本介绍
DataHub服务是阿里云提供的流式数据处理服务，它提供流式数据的发布 (Publish)和订阅 (Subscribe)的功能，让您可以轻松构建基于流式数据的分析和应用。

DataHub服务可以对各种移动设备，应用软件，网站服务，传感器等产生的大量流数据进行持续不断的采集，存储和处理。

DataHub服务基于阿里云自研的飞天平台，具有高可用，低延迟，高可扩展，高吞吐的特点。

DataHub与阿里云流计算引擎StreamSQL无缝连接，用户可以轻松使用SQL进行流数据分析。

# DataHub 名词解释

| 概念 | 介绍 |
|--------|-------|
| Project|项目（Project）是 Datahub 的基本组织单元,下面包含多个Topic。 |
| Topic | Topic是Datahub服务订阅和发布的最小单位，用户可以用Topic来表示一类或者一种流数据。 |
| Shard| Shard表示对一个Topic进行数据传输的并发通道，每个Shard会有对应的ID。|
| LifeCycle|写入到Datahub服务中的数据会被定期回收，创建Topic后会以天为单位回收数据。目前此选项不生效，默认值为3天 。|
| Record | 用户使用Datahub进行数据发布和订阅的基本单位。Datahub中在线数据的Record都会赋予一个ID，此ID在Shard中唯一。|
| Cursor | 表示Record在Shard中的特定位置，用于从该位置开始读取数据; 利用timestamp可以获取该值;|

# DataHub SDK快速指引

| 参数列表 | Value |
| ---- | ---- |
| DATAHUB_ENDPOINT | DataHub服务地址 |
| TEST_PROJECT | Project名称 |
| TEST_TOPIC | Topic名称 |
| TEST_SHARD | ShardId |

**1. 初始化DataHub Client**

运行示例前，设置环境变量 `ALIBABA_CLOUD_ACCESS_KEY_ID` 和 `ALIBABA_CLOUD_ACCESS_KEY_SECRET`，分别填入 AccessKey ID 和 AccessKey Secret。

    DatahubClient client = DatahubClientBuilder.newBuilder()
        .setDatahubConfig(new DatahubConfig(DATAHUB_ENDPOINT,
            new ICredentialAccount(EnvironmentVariableCredentialProvider.create())))
        .build();

**2. 创建Project和Topic**
    
    // create datahub project
    client.createProject(TEST_PROJECT, "project comment");
    
    // create datahub tuple topic
    RecordSchema schema = new RecordSchema();
    schema.addField(new Field("field1", FieldType.STRING));
    schema.addField(new Field("field2", FieldType.BIGINT));
    client.createTopic(TEST_PROJECT, TEST_TOPIC, 4, 1, RecordType.TUPLE, schema, "topic comment");
    client.waitForShardReady(TEST_PROJECT, TEST_TOPIC);

**3. 读写数据**

数据读写推荐使用client-library（High-Level SDK的Producer/Consumer），以下仅为Low-Level API用法演示，SDK选型参见：https://help.aliyun.com/zh/datahub/developer-reference/sdk-overview

    // put tuple records by shard
    RecordSchema schema = new RecordSchema();
    schema.addField(new Field("field1", FieldType.STRING));
    schema.addField(new Field("field2", FieldType.BIGINT));

    List<RecordEntry> recordEntries = new ArrayList<>();
    for (int cnt = 0; cnt < 10; ++cnt) {
        RecordEntry entry = new RecordEntry();
        entry.addAttribute("key1", "value1");
        entry.addAttribute("key2", "value2");
        
        TupleRecordData data = new TupleRecordData(schema);
        data.setField("field1", "testValue");
        data.setField("field2", 1);
        
        entry.setRecordData(data);
        recordEntries.add(entry);
    }
    client.putRecordsByShard(TEST_PROJECT, TEST_TOPIC, TEST_SHARD, recordEntries);

    // get tuple records by shard
    GetCursorResult getCursorResult = client.getCursor(TEST_PROJECT, TEST_TOPIC, TEST_SHARD, CursorType.SEQUENCE, 0);
    GetRecordsResult getRecordsResult = client.getRecords(TEST_PROJECT, TEST_TOPIC, TEST_SHARD, schema, getCursorResult.getCursor(), 100);
    for (RecordEntry entry : getRecordsResult.getRecords()) {
        TupleRecordData data = (TupleRecordData) entry.getRecordData();
        System.out.println("field1:" + data.getField(0) + ", field2:" + data.getField("field2"));
    }
