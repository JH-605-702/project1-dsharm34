/**
 * Created by: Deven Sharma
 * Created on 2/1/26
 * 
 * Endpoints has logic for all REST endpoints
 */

package html.microservice.rest;

import java.text.DecimalFormat;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.ExecutionException;

import javax.ws.rs.Consumes;
import javax.ws.rs.FormParam;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.core.MediaType;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.json.*;
import org.json.JSONObject;

import html.microservice.KafkaProperties;



@Path("onboardProcess")
public class Endpoints
{
	
	
	@POST
	@Consumes(MediaType.APPLICATION_FORM_URLENCODED)
	@Produces(MediaType.TEXT_HTML)
	public String onboard(@FormParam("firstName") String firstName, @FormParam("date") String date, 
			@FormParam("lastName") String lastName, @FormParam("employeeID") String employeeID, @FormParam("employeePhone") String employeePhone ,
			@FormParam("employeeAddress") String employeeAddress) throws InterruptedException, ExecutionException {
		
		//Put params into a string array for ease of conversion to JSON
		//String[] params = new String[] {firstName, lastName, employeeID, employeePhone, employeeAddress, date};
		//Duration duration = Duration.ofSeconds(Long.MAX_VALUE, 999_999_999);
		/**
		 * Is the return HTML output. Done like this to begin building process
		 */
		String returnHTMLString = "<html>"
				+ "<head>"
				+ "<title>Employee Onboarding</title>"
				+ "</head>"
				+ "<body>";
		//Used to compact all of the input into one json string for sending
		String jsonString = new JSONObject().put("firstName", firstName)
				.put("lastName", lastName).put("employeeID", employeeID).put("employeePhone", employeePhone).put("employeeAddress", employeeAddress)
				.put("date", date).toString();
		//returnHTMLString += "<p>" + jsonString + "</p>";
		//System.out.println(jsonString);
		
		KafkaProducer<String, String> producer = new KafkaProducer<String, String>(KafkaProperties.getProducerProperties());
		ProducerRecord<String, String> record = new ProducerRecord<String, String>("transform_onboarding", jsonString);
		KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(KafkaProperties.getConsumerProperties());
		consumer.subscribe(Collections.singletonList("html_onboarding"));
		RecordMetadata data = producer.send(record).get();
		producer.flush();
		//returnHTMLString += data.toString() + "</body>"
				//+ "</html>";
		
		ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(Long.MAX_VALUE));
		for (ConsumerRecord<String, String> recieveRecord : records) 
		{
			returnHTMLString += "<p>" + recieveRecord.value() + "</p>";
		}
		
		returnHTMLString +="</body>"
				+ "</html>";
				
		producer.close();
		consumer.close();
		
		return returnHTMLString;
	
	}

}
