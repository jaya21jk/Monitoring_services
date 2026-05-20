package com.syniverse.monitoring.serializers;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.syniverse.monitoring.proto.MonitoringRecord;

public class ProtobufSerializer extends Serializer<MonitoringRecord> {

    @Override
    public void write(Kryo kryo, Output output, MonitoringRecord message) {
        byte[] bytes = message.toByteArray();
        output.writeInt(bytes.length);
        output.writeBytes(bytes);
    }

    @Override
    public MonitoringRecord read(Kryo kryo, Input input, Class<MonitoringRecord> type) {
        int length = input.readInt();
        byte[] bytes = input.readBytes(length);

        try {
            return MonitoringRecord.parseFrom(bytes);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize MonitoringRecord", e);
        }
    }
}