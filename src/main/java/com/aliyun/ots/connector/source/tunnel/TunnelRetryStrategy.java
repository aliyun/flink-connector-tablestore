package com.aliyun.ots.connector.source.tunnel;

import java.util.concurrent.TimeUnit;

import com.alicloud.openservices.tablestore.model.DefaultRetryStrategy;

/**
 * Retry Strategy for OTS tunnel source.
 */
public class TunnelRetryStrategy extends DefaultRetryStrategy {

    private final long retryTimeout;
    private final TimeUnit retryTimeUnit;

    public TunnelRetryStrategy(long timeout, TimeUnit unit) {
        super(timeout, unit);
        this.retryTimeout = timeout;
        this.retryTimeUnit = unit;
    }

    protected boolean retryNotMatterActions(String errorCode, String errorMessage) {
        return super.retryNotMatterActions(errorCode, errorMessage)
                ||
                /** the place different with DefaultRetryStrategy */
                errorCode.equals("OTSTunnelServerUnavailable");
    }

    protected boolean isIdempotent(String action) {
        return super.isIdempotent(action)
                || action.equals("tunnel/getcheckpoint")
                || action.equals("tunnel/readrecords")
                || action.equals("tunnel/checkpoint")
                || action.equals("tunnel/describe");
    }

    public com.alicloud.openservices.tablestore.model.RetryStrategy clone() {
        return new TunnelRetryStrategy(retryTimeout, retryTimeUnit);
    }

    /**
     * Retry Strategy mode used in source function fetching data from OTS tunnel.
     */
    public enum RetryStrategy {
        COUNT,
        TIME
    }
}