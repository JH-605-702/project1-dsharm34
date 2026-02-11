package transform.microservice;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import javax.servlet.*;
import javax.servlet.annotation.WebListener;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.json.JSONObject;



@WebListener
public class TransformerGenericServlet extends GenericServlet
{


	@Override
	public void service(ServletRequest req, ServletResponse res) throws ServletException, IOException
	{
		// TODO Auto-generated method stub
		
	}
	
	public void init()
	{
		Duration duration = Duration.ofSeconds(Long.MAX_VALUE, 999_999_999);
		KafkaProducer<String, String> producer = new KafkaProducer<String, String>(TransformerKafkaProperties.getProperties());
		KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(TransformerKafkaProperties.getProperties());
		
		consumer.subscribe(Collections.singletonList("transform_onboarding"));
		while(true)
		{
			List<String> errors = new ArrayList();
			ConsumerRecords<String, String> records = consumer.poll(duration);
		    for (ConsumerRecord<String, String> record : records) 
		    {
		    	JSONObject json = new JSONObject(record.value());
		    	if(((String) json.get("firstName")).isBlank())
				{
					errors.add("No first name entered");				
				}
				if(((String) json.get("lastName")).isBlank())
				{
					errors.add("No last name entered");
					
				}
				if(((String) json.get("employeeID")).isBlank() || ((String) json.get("employeeID")).matches("[0-9]+") )
				{
					errors.add("Incorrect Employee ID");
				}
				if(((String) json.get("employeePhone")).isBlank()|| ((String) json.get("employeePhone")).matches("[0-9]+"))
				{
					errors.add("Incorrect Phone value");	
				}
				if(((String) json.get("employeeAddress")).isBlank())
				{
					errors.add("Incorrect Address");	
				}
				if(((String) json.get("date")).isBlank())
				{
					errors.add("No Date entered");	
				}
				
				
				
				
				if(!errors.isEmpty())
				{
					ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("html_onboarding", errors.toString());
					producer.send(produceRecord);
					producer.flush();					
				}
				else
				{
					ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("sql_onboardng", json.toString());
					producer.send(produceRecord);
					producer.flush();
				}
		    }
		}
		
		
		//Do stuff here
	}

}
