//package com.demo.consumer;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.stereotype.Component;
//
//@Component
//public class KafkaConsume {
//
//    @Autowired
//    private KafkaTemplate kafkaTemplate;
//
//    @KafkaListener(topics = "my-topic", groupId = "my-new-group")
//    public void listen1(String message){
//        System.out.println("Received Message 1:" + message);
//    }
//
//    @KafkaListener(topics = "my-topic", groupId = "my-new-group")
//    public void listen2(String message){
//        System.out.println("Received Message 2:"+message);
//    }
//
//    @KafkaListener(topics = "my-topic-new", groupId = "my-new-group-rider")
//    public void listenToRiderLocation(RiderLocation riderLocation){
//        System.out.println("Rider Location:"+ riderLocation.toString());
//    }
//
//
//}
