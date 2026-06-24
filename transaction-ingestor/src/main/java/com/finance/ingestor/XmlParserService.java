package com.finance.ingestor;

import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class XmlParserService {

    private static final Logger LOG = LoggerFactory.getLogger(XmlParserService.class);
    private final XmlMapper xmlMapper = new XmlMapper();

    public TransactionEvent parseIso20022(String xml) {
        try {
            return xmlMapper.readValue(xml, TransactionEvent.class);
        } catch (IOException e) {
            LOG.error("Failed to parse ISO 20022 XML: {}", xml, e);
            return null;
        }
    }
}
