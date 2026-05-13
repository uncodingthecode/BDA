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

/*

==============================
COMMANDS TO RUN MAPREDUCE
==============================

1. Start Hadoop

start-dfs.sh
start-yarn.sh


2. Check Services

jps


3. Create Input File

nano input.txt


4. Create HDFS Input Folder

hdfs dfs -mkdir /input


5. Remove Old Input File (if exists)

hdfs dfs -rm /input/input.txt


6. Upload Input File to HDFS

hdfs dfs -put input.txt /input


7. Compile Java Program

javac --release 8 -cp $(hadoop classpath) -d wordcount_classes WordCount.java


8. Create Jar File

jar -cvf wordcount.jar -C wordcount_classes/ .


9. Remove Old Output Folder

hdfs dfs -rm -r /output


10. Run MapReduce Program

hadoop jar wordcount.jar WordCount /input /output


11. View Output

hdfs dfs -cat /output/part-r-00000


==============================
COMMON MODIFICATIONS
==============================

TOP 5 FREQUENT:
Use:
map.descendingMap()

if(count == 5)


TOP 10 FREQUENT:
if(count == 10)


LEAST 5 FREQUENT:
Replace:
map.descendingMap().entrySet()

with:
map.entrySet()


3RD MOST FREQUENT:
if(count == 3)


WORDS OCCURRING MORE THAN 3 TIMES:
Replace:
map.put(sum,key.toString());

with:

if(sum > 3)
{
    context.write(key,
        new IntWritable(sum));
}

and remove cleanup()


NORMAL WORDCOUNT:
Replace:
map.put(sum,key.toString());

with:

context.write(key,
    new IntWritable(sum));

and remove cleanup()

*/