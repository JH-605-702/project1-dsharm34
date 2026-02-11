package transform.microservice;

import java.util.Properties;

import org.apache.kafka.clients.*;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.*;

public class TransformerKafkaProperties
{
	static Properties properties;
	
	static 
	{
		 properties = new Properties();
		 properties.setProperty("bootstrap.servers", "boot-unh.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9094,"
			 		+ "boot-l15.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9094,"
			 		+ "boot-dio.microservicecluster.khyyw2.c2.kafka.us-east-2.amazonaws.com:9094");

		 properties.setProperty("key.serializer", StringSerializer.class.getName());
		 properties.setProperty("value.serializer", StringSerializer.class.getName());
		 properties.setProperty("key.deserializer",  StringDeserializer.class.getName());
		 properties.setProperty("value.deserializer", StringDeserializer.class.getName());
	}
	 TransformerKafkaProperties()
	{

	}
	
	 static Properties getProperties()
	 {
		 return properties;
	 }
}
