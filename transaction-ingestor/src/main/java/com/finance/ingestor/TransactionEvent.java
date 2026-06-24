package com.finance.ingestor;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import com.fasterxml.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

@JsonIgnoreProperties(ignoreUnknown = true)
@JacksonXmlRootElement(localName = "PmtTx")
public record TransactionEvent(
    @JacksonXmlProperty(localName = "TxId")
    String transactionId,
    @JacksonXmlProperty(localName = "AcctId")
    String accountId,
    @JacksonXmlProperty(localName = "Amt")
    double amount,
    @JacksonXmlProperty(localName = "Ccy")
    String currency,
    @JacksonXmlProperty(localName = "Ts")
    long timestamp
) {}
