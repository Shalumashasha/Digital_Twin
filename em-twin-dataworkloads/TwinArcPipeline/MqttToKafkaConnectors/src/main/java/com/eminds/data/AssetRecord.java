//working final

package com.eminds.data;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class AssetRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    public String asset_id;
    public String sensor_type;
    public String timestamp;
    public Map<String, String> sensor_data;

    public AssetRecord() {}

    public AssetRecord(String assetId, String sensorType, String ts, Map<String, String> data) {
        this.asset_id = assetId;
        this.sensor_type = sensorType;
        this.timestamp = ts;
        this.sensor_data = data;
    }

    @Override
    public String toString() {
        return "AssetRecord{" +
                "asset_id='" + asset_id + '\'' +
                ", sensor_type='" + sensor_type + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", sensor_data=" + sensor_data +
                '}';
    }
}