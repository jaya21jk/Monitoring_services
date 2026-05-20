package com.syniverse.monitoring.serializers;

import com.syniverse.monitoring.proto.MonitoringRecord;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

public class ProtobufDeserializationSchema implements DeserializationSchema<MonitoringRecord> {

    @Override
    public MonitoringRecord deserialize(byte[] message) throws IOException {
        try {
            return MonitoringRecord.parseFrom(message);
        } catch (Exception e) {
            throw new IOException("Failed to deserialize Protobuf message", e);
        }
    }

    @Override
    public boolean isEndOfStream(MonitoringRecord nextElement) {
        return false;
    }

    @Override
    public TypeInformation<MonitoringRecord> getProducedType() {
        return TypeInformation.of(MonitoringRecord.class);
    }
}