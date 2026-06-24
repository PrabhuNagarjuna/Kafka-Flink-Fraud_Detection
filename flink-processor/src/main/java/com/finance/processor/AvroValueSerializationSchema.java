package com.finance.processor;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Collections;
import java.util.Map;

public class AvroValueSerializationSchema<T extends SpecificRecord> implements SerializationSchema<T> {

    private final Class<T> recordType;
    private final String schemaRegistryUrl;
    private transient KafkaAvroSerializer serializer;

    public AvroValueSerializationSchema(Class<T> recordType, String schemaRegistryUrl) {
        this.recordType = recordType;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Override
    public void open(InitializationContext context) {
        SchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 100);
        this.serializer = new KafkaAvroSerializer(schemaRegistryClient);
        this.serializer.configure(Collections.singletonMap("schema.registry.url", schemaRegistryUrl), false);
    }

    @Override
    public byte[] serialize(T element) {
        if (serializer == null) {
            open(null);
        }
        // The topic is not used by KafkaAvroSerializer when serializing values
        return serializer.serialize(null, element);
    }
}
