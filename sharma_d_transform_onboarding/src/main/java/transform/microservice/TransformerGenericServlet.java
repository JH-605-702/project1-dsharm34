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
		Duration duration = Duration.ofMillis(Long.MAX_VALUE);

		
		
		while(true)
		{
			List<String> errors = new ArrayList<String>();
			try(KafkaProducer<String, String> producer = new KafkaProducer<String, String>(TransformerKafkaProperties.getProducerProperties());
					KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(TransformerKafkaProperties.getConsumerProperties());)
			{
				consumer.subscribe(Collections.singletonList("transform_onboarding"));
				{
					ConsumerRecords<String, String> records = consumer.poll(duration);
				    for (ConsumerRecord<String, String> record : records) 
				    {
						/*ProducerRecord<String, String> produce2Record = new ProducerRecord<String, String>("html_onboarding", "recieved");
						producer.send(produce2Record).get();
						producer.flush();*/
				    	
				    	JSONObject json = new JSONObject(record.value());
				    	
				    	/*ProducerRecord<String, String> produce2Record = new ProducerRecord<String, String>("html_onboarding", json.toString());
						producer.send(produce2Record).get();
						producer.flush();*/
						
				    	
				    	
				    	if(((String) json.get("firstName")).isBlank())
						{
							errors.add("No first name entered");				
						}
						if(((String) json.get("lastName")).isBlank())
						{
							errors.add("No last name entered");
							
						}
						if(((String) json.get("employeeID")).isBlank() || !(((String) json.get("employeeID")).matches("[0-9]+")) )
						{
							errors.add("Incorrect Employee ID");
						}
						if(((String) json.get("employeePhone")).isBlank()|| !(((String) json.get("employeePhone")).matches("[0-9]+")))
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
							ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("sql_onboarding", json.toString());
							producer.send(produceRecord);
							producer.flush();
						}
						
						
				    }
				}
			}
			catch (Exception e)
			{
				//want to just swallow exception and redo
			}
		}
		
		
		//Do stuff here
	}

}
