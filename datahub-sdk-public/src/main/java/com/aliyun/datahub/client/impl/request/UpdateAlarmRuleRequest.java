package com.aliyun.datahub.client.impl.request;

import com.aliyun.datahub.client.model.AlarmRule;
import com.fasterxml.jackson.annotation.JsonProperty;

public class UpdateAlarmRuleRequest extends BaseRequest {
    @JsonProperty("Rule")
    private AlarmRule rule;

    public UpdateAlarmRuleRequest() {
        setAction("update");
    }

    public AlarmRule getRule() {
        return rule;
    }

    public UpdateAlarmRuleRequest setRule(AlarmRule rule) {
        this.rule = rule;
        return this;
    }
}
