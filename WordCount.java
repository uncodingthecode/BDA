import java.io.IOException;
import java.util.StringTokenizer;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {

    // Mapper Class
    public static class MyMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        IntWritable one = new IntWritable(1);
        Text word = new Text();

        public void map(Object key, Text value,
                        Context context)
                throws IOException, InterruptedException {

            StringTokenizer itr =
                    new StringTokenizer(value.toString());

            while (itr.hasMoreTokens()) {

                word.set(itr.nextToken());

                context.write(word, one);
            }
        }
    }

    // Reducer Class
    public static class MyReducer
            extends Reducer<Text, IntWritable,
                            Text, IntWritable> {

        private TreeMap<Integer, String> map =
                new TreeMap<>();

        public void reduce(Text key,
                           Iterable<IntWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            int sum = 0;

            for (IntWritable val : values) {
                sum += val.get();
            }

            // STORE FREQUENCIES
            map.put(sum, key.toString());

            /*
            FOR NORMAL WORDCOUNT USE:

            context.write(key,
                    new IntWritable(sum));
            */
        }

        protected void cleanup(Context context)
                throws IOException, InterruptedException {

            int count = 0;

            // DESCENDING = TOP FREQUENT
            for (Map.Entry<Integer, String> entry :
                    map.descendingMap().entrySet()) {

                context.write(
                        new Text(entry.getValue()),
                        new IntWritable(entry.getKey())
                );

                count++;

                // CHANGE LIMIT HERE
                if (count == 5)
                    break;
            }
        }
    }

    // Driver Class
    public static void main(String[] args)
            throws Exception {

        Configuration conf = new Configuration();

        Job job = Job.getInstance(conf,
                "Word Count");

        job.setJarByClass(WordCount.class);

        job.setMapperClass(MyMapper.class);

        job.setReducerClass(MyReducer.class);

        job.setOutputKeyClass(Text.class);

        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true) ? 0 : 1
        );
    }
}
