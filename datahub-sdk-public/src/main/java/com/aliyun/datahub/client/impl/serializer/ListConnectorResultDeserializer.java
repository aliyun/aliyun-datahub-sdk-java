package com.aliyun.datahub.client.impl.serializer;

import com.aliyun.datahub.client.model.ConnectorEntry;
import com.aliyun.datahub.client.model.ListConnectorResult;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class ListConnectorResultDeserializer extends JsonDeserializer<ListConnectorResult> {
    @Override
    public ListConnectorResult deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException, JsonProcessingException {
        ListConnectorResult result = new ListConnectorResult();
        JsonNode tree = jsonParser.getCodec().readTree(jsonParser);
        JsonNode node = tree.get("Connectors");
        if (node != null && node.isArray()) {
            List<String> arrList = new ArrayList<>();
            for (JsonNode fNode : node) {
                arrList.add(fNode.asText());
            }
            result.setConnectorNames(arrList);
            result.setConnectorIds(arrList);
        }

        JsonNode detailsNode = tree.get("ConnectorDetails");
        if (detailsNode != null && detailsNode.isArray()) {
            List<ConnectorEntry> details = new ArrayList<>();
            for (JsonNode detailNode : detailsNode) {
                ConnectorEntry detail = jsonParser.getCodec().treeToValue(detailNode, ConnectorEntry.class);
                details.add(detail);
            }
            result.setConnectorDetails(details);
        }
        return result;
    }
}
