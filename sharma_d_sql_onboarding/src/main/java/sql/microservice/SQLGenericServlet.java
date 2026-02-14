package sql.microservice;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

import javax.servlet.*;
import javax.servlet.annotation.WebListener;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.json.JSONObject;

import com.mysql.cj.jdbc.Driver;

import sql.microservice.SQLKafkaProperties;

@WebListener
public class SQLGenericServlet extends GenericServlet
{

	private final static String url = "jdbc:mysql://database-1.c7wc4kg4kmec.us-east-2.rds.amazonaws.com:3306/";
	private final static String driver = "com.mysql.cj.jdbc.Driver";
	private final static String user = "admin";
	private final static String pass = "password";
	private final static String db = "employeeInfo";
	private final static String options = "?useSSL=false";
	private static String driverError = "";

	@Override
	public void service(ServletRequest req, ServletResponse res) throws ServletException, IOException
	{
		// TODO Auto-generated method stub

	}

	public void init()
	{
		try
		{	
			Class.forName("com.mysql.cj.jdbc.Driver");
		} 
		catch (ClassNotFoundException e) 
		{

		driverError = "com.mysql.cj.jdbc.Driver Class not found." + e.toString();

		}
		Duration duration = Duration.ofMillis(Long.MAX_VALUE);
		//System.out.print("test3");
		String query = "INSERT INTO Employees (firstName, lastName, employeeID, phone, employeeAddress, date)"
				+ "VALUES ( ?, ?, ?, ?, ?, ?)";

		while (true)
		{
			//KafkaProducer<String, String> producer = new KafkaProducer<String, String>(SQLKafkaProperties.getProperties());
			//KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(SQLKafkaProperties.getProperties());
			
			try(KafkaProducer<String, String> producer = new KafkaProducer<String, String>(SQLKafkaProperties.getProducerProperties());
					KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(SQLKafkaProperties.getConsumerProperties());)
			{
				consumer.subscribe(Collections.singletonList("sql_onboarding"));
				ConsumerRecords<String, String> records = consumer.poll(duration);
				
				for (ConsumerRecord<String, String> record : records) 
				{
					/*ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("html_onboarding", "Employee Added to Database");
					producer.send(produceRecord);
					producer.flush();*/
					
					JSONObject json = new JSONObject(record.value());
					try(Connection connection = DriverManager.getConnection(url + db + options, user, pass);
							PreparedStatement statement = connection.prepareStatement(query))
					{
						statement.setString(1, json.getString("firstName"));
						statement.setString(2, json.getString("lastName") );
						statement.setString(3, json.getString("employeeID"));
						statement.setString(4, json.getString("employeePhone") );
						statement.setString(5, json.getString("employeeAddress"));
						statement.setString(6, json.getString("date") );
								
								
						int results = statement.executeUpdate();
						if(results != 0)
						{

							ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("html_onboarding", "Employee Added to Database");
							producer.send(produceRecord);
							producer.flush();
						}
						else
						{
							ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("html_onboarding", "Error: Did not write to database.");
							producer.send(produceRecord);
							producer.flush();
						}
	
		
					}
					catch(Exception e)
					{
						List<Enumeration<java.sql.Driver>> enumValues = Arrays.asList(DriverManager.getDrivers());
						ProducerRecord<String, String> produceRecord = new ProducerRecord<String, String>("html_onboarding", "Error during processing:" 
								+ e.toString() +  enumValues.toString());
						producer.send(produceRecord);
						producer.flush();
	
						//Do stuff here
					}
					
				}
			}
			catch(Exception e)
			{
				//want to just swallow exception and redo
			}
		}
	}
}
