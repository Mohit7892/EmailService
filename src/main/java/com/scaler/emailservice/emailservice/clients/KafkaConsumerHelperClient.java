package com.scaler.emailservice.emailservice.clients;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.scaler.emailservice.emailservice.dtos.EmailDto;
import com.scaler.emailservice.emailservice.utils.EmailUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import javax.mail.Authenticator;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import java.util.Properties;

@Component
public class KafkaConsumerHelperClient {

    //listen to the event from kafka producer and
    // de-serlize the message to send email

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "USER_SIGNUP", groupId = "email-service-group")
    public void sendEmail(String emailContent) throws JsonProcessingException {
        EmailDto emailDto = objectMapper.readValue(emailContent, EmailDto.class);

        //creating props for TLS auth
        System.out.println("TLSEmail Start");
        Properties props = new Properties();
        props.put("mail.smtp.host", "smtp.gmail.com"); //SMTP Host
        props.put("mail.smtp.port", "587"); //TLS Port
        props.put("mail.smtp.auth", "true"); //enable authentication
        props.put("mail.smtp.starttls.enable", "true"); //enable STARTTLS

        //create Authenticator object to pass in Session.getInstance argument
        Authenticator auth = new Authenticator() {
            //override the getPasswordAuthentication method
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(emailDto.getFrom(), "ulzh lkjd qaga tobl");
            }
        };
        Session session = Session.getInstance(props, auth);

        EmailUtil.sendEmail(session, emailDto.getTo(), emailDto.getSubject(),
                emailDto.getBody());
    }
}
