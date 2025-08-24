package ma.enset;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;

import java.util.Properties;

public class MeteoApp {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("application.id", "weather-streams-app");
        props.put("bootstrap.servers", "localhost:9092");
        props.put("default.key.serde", Serdes.String().getClass());
        props.put("default.value.serde", Serdes.String().getClass());

        // Construire le flux
        StreamsBuilder builder = new StreamsBuilder();

        // Lire depuis le topic weather-data
        KStream<String, String> weatherStream = builder.stream("weather-data");

        // Transformation 1: Filtrer la température supérieur à 30°C
        KStream<String, String> filtredweather = weatherStream.filter((key, value) -> {
            String[] parts = value.split(",");
            double tempC = Double.parseDouble(parts[1]);
            return tempC > 30.0;
        });

        // Transformation 2 : Converture la temperature en  Fahrenheit

        KStream<String, String> convertedTemp = filtredweather.mapValues(val -> {
            String[] parts = val.split(",");
            String station = parts[0];
            double tempC = Double.parseDouble(parts[1]);
            double tempF = (tempC * 9 / 5) + 32;
            return station + "," + tempF;
        });


        // Transformation 3 : Grouper les donnéés par station
        KGroupedStream<String, String> groupedWeather = convertedTemp.groupBy((key, value) -> value.split(",")[0]);

        // Agrégation pour calculer les moyennes
        KTable<String, String> stationAverages = groupedWeather.aggregate(
                () -> "0.0,0.0,0", // sumTemp, sumHum, count

                (station, newVal, aggVal) -> {
                    String[] newParts = newVal.split(",");
                    String[] aggParts = aggVal.split(",");

                    double newTemp = Double.parseDouble(newParts[1]);
                    double newHum = Double.parseDouble(newParts[2]);

                    double sumTemp = Double.parseDouble(aggParts[0]) + newTemp;
                    double sumHum = Double.parseDouble(aggParts[1]) + newHum;
                    int count = Integer.parseInt(aggParts[2]) + 1;

                    return sumTemp + "," + sumHum + "," + count;
                },
                Materialized.with(Serdes.String(), Serdes.String())
        ).mapValues(value -> {
            String[] parts = value.split(",");
            double sumTemp = Double.parseDouble(parts[0]);
            double sumHum = Double.parseDouble(parts[1]);
            int count = Integer.parseInt(parts[2]);

            double avgTemp = sumTemp / count;
            double avgHum = sumHum / count;

            return "Température Moyenne = " + avgTemp + "°F, Humidité Moyenne = " + avgHum + "%";

        });

        // 6. Écrire le résultat
        stationAverages.toStream().to("station-averages");

        // Démarrer kafka Streams
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

//        // Arret propre
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
