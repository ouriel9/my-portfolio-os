import Toybox.Lang;
import Toybox.Sensor;

// The wrist's accelerometer during one set, for RepCount (requests §7, D71). Session turns it on
// when a set the phone marked with a movement class starts and off when it ends, so the sensor
// runs only while a counted set runs: 25 samples a second (or the watch's most, if lower),
// delivered once a second (Sensor.registerSensorDataListener, API 2.3.0; one such request per
// app; the heart rate does not use it). A watch without it, or a request the system refuses,
// counts nothing: begin() is false and the set is logged as before.
class RepSensor {
    const HZ = 25;

    var count as RepCount;
    private var _on as Boolean = false;

    function initialize() {
        count = new RepCount();
    }

    // Count a new set of movement class `cls` from now; false when the watch cannot.
    function begin(cls as Number) as Boolean {
        end();
        if (!(Sensor has :registerSensorDataListener)) {
            return false;
        }
        var hz = HZ;
        if (Sensor has :getMaxSampleRate) {
            var max = Sensor.getMaxSampleRate();
            if (max > 0 && max < hz) {
                hz = max;
            }
        }
        var accel = {:enabled => true, :sampleRate => hz};
        try {
            Sensor.registerSensorDataListener(method(:onData), {:period => 1, :accelerometer => accel});
        } catch (e) {
            return false;
        }
        count.begin(cls, hz);
        _on = true;
        return true;
    }

    // The sensor off (the count so far stays readable).
    function end() as Void {
        if (!_on) {
            return;
        }
        _on = false;
        try {
            Sensor.unregisterSensorDataListener();
        } catch (e) {
        }
    }

    // A second of samples.
    function onData(data as Sensor.SensorData) as Void {
        var a = data.accelerometerData;
        if (_on && a != null) {
            count.feed(a.x, a.y, a.z);
        }
    }
}
