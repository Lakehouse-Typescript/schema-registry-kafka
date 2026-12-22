import base64
import json
import sys

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer, JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer, ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

file = descriptor_pb2.FileDescriptorProto(name="orders.proto", package="example", syntax="proto3")
file.message_type.add(name="Other")
order = file.message_type.add(name="Order")
nested = order.nested_type.add(name="Detail")
nested.field.add(name="id", number=1, label=1, type=9)
pool = descriptor_pool.DescriptorPool()
pool.Add(file)
ProtoOrder = message_factory.GetMessageClass(pool.FindMessageTypeByName("example.Order.Detail"))

client = SchemaRegistryClient({"url": sys.argv[1]})
avro = json.dumps({"type": "record", "name": "Order", "fields": [{"name": "id", "type": "string"}]})
json_schema = json.dumps({"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]})
topics = {"avro": "python-avro", "bytes": "python-bytes", "json": "python-json", "proto": "python-proto"}
contexts = {name: SerializationContext(topic, MessageField.VALUE) for name, topic in topics.items()}

if sys.argv[2] == "produce":
    writers = {
        "avro": AvroSerializer(client, avro),
        "bytes": AvroSerializer(client, json.dumps("bytes")),
        "json": JSONSerializer(json_schema, client),
        "proto": ProtobufSerializer(ProtoOrder, client),
    }
    values = {"avro": {"id": "avro"}, "bytes": b"bytes", "json": {"id": "json"}, "proto": ProtoOrder(id="proto")}
    result = {name: base64.b64encode(writer(values[name], contexts[name])).decode("ascii")
              for name, writer in writers.items()}
    print(json.dumps(result))
else:
    frames = json.load(sys.stdin)
    readers = {
        "avro": AvroDeserializer(client),
        "bytes": AvroDeserializer(client),
        "json": JSONDeserializer(None, schema_registry_client=client),
        "proto": ProtobufDeserializer(ProtoOrder, schema_registry_client=client),
    }
    result = {name: reader(base64.b64decode(frames[name]), contexts[name]) for name, reader in readers.items()}
    text_proto = readers["proto"](base64.b64decode(frames["protoText"]), contexts["proto"])
    assert result["avro"]["id"] == "avro"
    assert result["bytes"] == b"bytes"
    assert result["json"]["id"] == "json"
    assert result["proto"].id == "proto"
    assert text_proto.id == "proto"
    print("Python decoded all formats")
