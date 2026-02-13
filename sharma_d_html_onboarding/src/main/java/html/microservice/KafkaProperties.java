package html.microservice;

import java.util.Properties;

import org.apache.kafka.clients.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;


public class KafkaProperties
{
	static Properties producerProperties;
	static Properties consumerProperties;
	static
	{
		
		producerProperties = new Properties();
		producerProperties.setProperty("bootstrap.servers", "boot-l15.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092,"
				+ "boot-unh.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092,"
				+ "boot-dio.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092");

		producerProperties.setProperty("key.serializer", StringSerializer.class.getName());
		producerProperties.setProperty("value.serializer", StringSerializer.class.getName());
		producerProperties.setProperty("key.deserializer",  StringDeserializer.class.getName());
		producerProperties.setProperty("value.deserializer", StringDeserializer.class.getName());
		producerProperties.setProperty("group.id", "htmlproducergroupId");
		
		consumerProperties = new Properties();
		consumerProperties.setProperty("bootstrap.servers", "boot-l15.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092,"
				+ "boot-unh.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092,"
				+ "boot-dio.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9092");

		consumerProperties.setProperty("key.deserializer",  StringDeserializer.class.getName());
		consumerProperties.setProperty("value.deserializer", StringDeserializer.class.getName());
		consumerProperties.setProperty("group.id", "htmlconsumergroupId");
	}
	 KafkaProperties()
	{
	}
	
	 public static Properties getProducerProperties()
	 {
		 return producerProperties;
	 }
	 public static Properties getConsumerProperties()
	 {
		 return consumerProperties;
	 }
}
