<%@ page language="java" contentType="text/html; charset=UTF-8"
	pageEncoding="UTF-8"%>
<%@ taglib prefix="c" uri="http://java.sun.com/jsp/jstl/core"%>

<!DOCTYPE html>

<html lang="en">
	<head>
		<title>Employee Onboarding</title>
	</head>
	<body>
				<form name="employeeForm" action="/sharma_d_html_onboarding/services/onboardProcess" method="POST">
					<!--  <p>Select Trail</p> 
					<select name="trail" id="trail"> 
					<%/* for(String hike: HikeType.getHikeNames()) 
					{
						out.write("<option value=\"" + hike + "\">" + hike);
					}
					*/
					%>
					</select> -->

					<p>Input Employee First Name</p>
					<br> <input type="TEXT" name="firstName" id="firstName" value="">
					<p>Input Employee Last Name</p>
					<br> <input type="TEXT" name="lastName" id="lastName" value="">
					<p>Input Employee ID (numbers only)</p>
					<br> <input type="TEXT" name="employeeID" id="employeeID" value="">
					<p>Input Employee Phone Number (no dashes)</p>
					<br> <input type="TEXT" name="employeePhone" id="employeePhone" value="">
					<p>Input Employee Address</p>
					<br> <input type="TEXT" name="employeeAddress" id="employeeAddress" value="">
					<p>Input Employee Start Date</p>
					<br> <input type="DATE" name="date" id="date" value="">
					<br> <input type="SUBMIT">
				</form>

</body>


</html>