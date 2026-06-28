package com.finance.processor;

import com.finance.schema.VelocityAlert;
import com.google.gson.Gson;
import com.ibm.mq.jms.MQQueueConnectionFactory;
import com.ibm.msg.client.wmq.WMQConstants;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import javax.jms.*;

public class IbmMqSink extends RichSinkFunction<VelocityAlert> {

    private transient Connection connection;
    private transient Session session;
    private transient MessageProducer producer;
    private transient Gson gson;

    private final String host;
    private final int port;
    private final String channel;
    private final String queueManager;
    private final String queueName;

    public IbmMqSink(String host, int port, String channel, String queueManager, String queueName) {
        this.host = host;
        this.port = port;
        this.channel = channel;
        this.queueManager = queueManager;
        this.queueName = queueName;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        MQQueueConnectionFactory factory = new MQQueueConnectionFactory();
        factory.setHostName(host);
        factory.setPort(port);
        factory.setChannel(channel);
        factory.setQueueManager(queueManager);
        factory.setTransportType(WMQConstants.WMQ_CM_CLIENT);

        connection = factory.createConnection();
        connection.start();
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Queue destination = session.createQueue(queueName);
        producer = session.createProducer(destination);
        gson = new Gson();
    }

    @Override
    public void invoke(VelocityAlert value, Context context) throws Exception {
        String alertJson = gson.toJson(value);
        TextMessage message = session.createTextMessage(alertJson);
        producer.send(message);
    }

    @Override
    public void close() throws Exception {
        if (producer != null) {
            producer.close();
        }
        if (session != null) {
            session.close();
        }
        if (connection != null) {
            connection.close();
        }
        super.close();
    }
}
