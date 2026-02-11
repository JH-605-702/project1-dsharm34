/**
 * Created by: Deven Sharma
 * Created on 2/1/2026
 * 
 * ApplicationConfig configures Rest endpoints
 */

package html.microservice;

import java.util.Set;

import javax.ws.rs.core.Application;

import html.microservice.rest.Endpoints;

@javax.ws.rs.ApplicationPath("services")
public class ApplicationConfig extends Application
{


	@Override
	public Set<Class<?>> getClasses() 
	{
		Set<Class<?>> resources = new java.util.HashSet<>();
		addRestResourceClasses(resources);
		return resources;

	}

	private void addRestResourceClasses(Set<Class<?>> resources) 
	{
		resources.add(Endpoints.class);
	}

	
	
	
}
