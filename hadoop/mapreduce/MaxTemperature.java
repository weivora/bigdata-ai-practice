package com.bigdata.parseweather;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Adapted from the MaxTemperature example in the training guide, upper volume, section 13.5. */
public final class MaxTemperature {
    public static final class TemperatureMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final int MISSING = 9999;

        @Override
        protected void map(LongWritable offset, Text record, Context context)
                throws IOException, InterruptedException {
            String line = record.toString();
            if (line.length() < 93) {
                context.getCounter("Input", "Short records").increment(1);
                return;
            }
            String year = line.substring(15, 19);
            String temperature = line.substring(87, 92);
            char quality = line.charAt(92);
            if (!year.matches("[0-9]{4}") || !temperature.matches("[+-][0-9]{4}")) {
                context.getCounter("Input", "Invalid fields").increment(1);
                return;
            }
            int value = Integer.parseInt(temperature);
            if (value == MISSING || "01459".indexOf(quality) < 0) {
                context.getCounter("Input", "Missing or rejected measurements").increment(1);
                return;
            }
            context.write(new Text(year), new IntWritable(value));
        }
    }

    public static final class MaximumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text year, Iterable<IntWritable> temperatures, Context context)
                throws IOException, InterruptedException {
            int maximum = Integer.MIN_VALUE;
            for (IntWritable temperature : temperatures) {
                maximum = Math.max(maximum, temperature.get());
            }
            context.write(year, new IntWritable(maximum));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: MaxTemperature <input path> <new output path>");
            System.exit(2);
        }

        Job job = Job.getInstance(new Configuration(), "MaxTemperature");
        job.setJarByClass(MaxTemperature.class);
        job.setMapperClass(TemperatureMapper.class);
        job.setReducerClass(MaximumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
