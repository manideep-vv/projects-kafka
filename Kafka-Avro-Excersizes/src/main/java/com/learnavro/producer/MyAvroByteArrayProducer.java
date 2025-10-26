package com.learnavro.producer;

import com.learnavro.pojo.Greeting;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;


public class MyAvroByteArrayProducer {
    private static final Logger log = LoggerFactory.getLogger(MyAvroByteArrayProducer.class);
    public static String topicName="santu";

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Properties p=new Properties();
        Callback c=(metadata,exception)->{
            if(exception==null){
                log.info("Record successfully inserted in partition --> {} offset --> {}", metadata.partition(),metadata.offset());
                System.out.println("record has been sent successfully to partition "+ metadata.partition()+" offset -->"+metadata.offset()+" topic -->"+ metadata.topic());
            }else{
                System.out.println("Exception came ");
                log.error("Exception occurred",exception);
            }
        };
        p.put(ProducerConfig.CLIENT_ID_CONFIG,"SDP");
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
//        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,5000);
//        p.put(ProducerConfig.RETRIES_CONFIG,0);


        KafkaProducer<String,byte[]> producer=new KafkaProducer<String, byte[]>(p);

        System.out.println("going to send record to topic "+topicName);

        IntStream.rangeClosed(0, 20).forEach(e -> {
            producer.send(new ProducerRecord<String, byte[]>(topicName, getByteData(e)), c);
        });
        int seconds=3;
        sleepForSeconds(seconds);
    }

    private static byte[] getByteData(int name) {
        Greeting g=Greeting.newBuilder().setGreeting("santoor"+name).build();
        byte[] byteData = new byte[0];
        try {
            byteData = g.toByteBuffer().array();
        } catch (IOException e) {
            log.error("Exception occurred while converting data into bytes array",e);
            throw new RuntimeException(e);
        }
        return byteData;
    }

    private static void sleepForSeconds(int seconds) {
        try {
            System.out.println("Thread is going to sleep for {} seconds"+seconds);
            Thread.sleep(seconds*1000);
            log.info("thread waken up from sleep after {}",seconds);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
