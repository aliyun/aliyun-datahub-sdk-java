package com.aliyun.datahub.client.impl.serializer;

import com.aliyun.datahub.client.model.GetAlarmRuleResult;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;

import java.io.IOException;

public class GetAlarmRuleResultDeserializer extends JsonDeserializer<GetAlarmRuleResult> {
    @Override
    public GetAlarmRuleResult deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException, JsonProcessingException {
        GetAlarmRuleResult result = new GetAlarmRuleResult();
        AlarmRuleEntryDeserializer.deserialize(result, jsonParser);
        return result;
    }
}
