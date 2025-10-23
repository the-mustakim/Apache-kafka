//package com.demo.producer;
//
//import jakarta.annotation.PostConstruct;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.web.bind.annotation.PostMapping;
//import org.springframework.web.bind.annotation.RequestMapping;
//import org.springframework.web.bind.annotation.RequestParam;
//import org.springframework.web.bind.annotation.RestController;
//
//import java.util.Map;
//
//@RestController
//@RequestMapping("/api")
//public class KafkaProducer {
//
//    private final KafkaTemplate<String, RiderLocation> kafkaTemplate;
//
//
//    public KafkaProducer(KafkaTemplate<String, RiderLocation> kafkaTemplate){
//        this.kafkaTemplate = kafkaTemplate;
//    }
//
//    /*@PostConstruct
//    public void checkConfig() {
//        Map<String, Object> configs = kafkaTemplate.getProducerFactory().getConfigurationProperties();
//        System.out.println("Producer Configs: " + configs);
//    }
//    */
//
//
//    @PostMapping("/send")
//    public String sendMessage(@RequestParam String message){
//        RiderLocation riderLocation = new RiderLocation("rider123", 28.61, 77.23);
//        //System.out.println("KafkaTemplate class: " + kafkaTemplate.getClass());
//        kafkaTemplate.send("my-topic-new", riderLocation);
//        return "Message sent: " + riderLocation.toString();
//    }
//
//}
