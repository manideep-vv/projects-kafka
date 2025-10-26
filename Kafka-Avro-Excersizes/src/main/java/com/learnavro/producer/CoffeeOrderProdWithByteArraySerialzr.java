package com.learnavro.producer;

import com.learnavro.pojo.*;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class CoffeeOrderProdWithByteArraySerialzr {
    public static String topic= "vepa";
    public static void main(String[] args) throws ExecutionException, InterruptedException {

        Callback c=(metadata, exception)->{
            if(exception==null){
                System.out.println("record has been sent successfully to partition "+ metadata.partition()+" offset -->"+metadata.offset()+" topic -->"+ metadata.topic());
            }else{
                System.err.println("Exception came ");
            }
        };
        Properties p=new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.CLIENT_ID_CONFIG,"Maruthi silver palace");


        KafkaProducer<String,byte[]> producer= new KafkaProducer<String, byte[]>(p);

        producer.send(new ProducerRecord<>(topic,createCoffeeOrder("Manideep")),c).get();

        System.out.println("program will be terminated now");

    }

    private static byte[] createCoffeeOrder(String name) {
//        OrderLineItem orderLineItem= OrderLineItem.newBuilder()
//                .setName("laptop")
//                .setQuantity(20)
//                .setSize(Size.SMALL)
//                .build();
        Address address=Address.newBuilder()
                .setCity("Chicago")
                .setCountry("USA")
                .setAddressLine1("Wells fargo north carolina")
                .setStateProvince("California")
                .setZip("234123")
                .build();

        Store store=Store.newBuilder()
                .setId(2)
                .setAddress(address)
                .build();
        CoffeeOrder c= CoffeeOrder.newBuilder()
//                .setId(20)
                .setName(name)
                .setNickName("Mannu")
//                .setOrderLineItems(List.of(orderLineItem))
//                .setStore(store)
//                .setStatus("IN progress")
                .build();
        try {
            return c.toByteBuffer().array();
        } catch (IOException e) {
            System.out.println(e);
        }
        return null;
    }

}
