# **General Description**
Our goal was to present and execute an alternative algorithm to tag psukim in texts.

The current algorithm was based on Bottom Up and merge approach while our algorithm uses the Top down and intersect approach.

The second part of out project was to run the algorithm on Spark- distributed platform to execrate run time execution.

Also, to make it possible to run all tag algorithm we wanted to make it as much as general as possible.

# **TopDown Algorithm**

The algorithm extract from the text all n-grams from 14-grams to 2-grams and then searching for a match in a top down maner (big n-grams to small ones).

We divided the n-grams to 3 ranges while in each range we deal slightly different.

For all n-grams we apply the “Search and tag” algorithm:

1. Search and try to find tags in this order:

    * Search the n-gram sequence precisely in Tanach index- we may find more than one match.

    * Search with Levinstein distance of size 1 for each long enough word- If we found tags after this steps we filter the ones with unlikely letters switch.

```java
private List<Document> searchByAllMeans(Span s, String text) {
        //1.exact in tanach
        List<Document>  docs= tanach.searchExactInText(text);
        if(docs.size()==0){
                //2. Fuzzy in Tanach
                docs= tanach.searchFuzzyInTextRestriction(s.getTextFormatted() , Config.MAX_EDITS , Config.MIN_WORD_LENGTH_FOR_FUZZY);
                if(docs.size()==0){
                    if (s.getStringExtra(AddTextWithShemAdnutTopDown.ADNUT_TEXT) != null)
                        docs = tanach.searchFuzzyInTextRestriction(s.getStringExtra(AddTextWithShemAdnutTopDown.ADNUT_TEXT), Config.MAX_EDITS, Config.MIN_WORD_LENGTH_FOR_FUZZY);
                }
                docs = filterOutExtremeEdits(docs,s);
        }
        return docs;
    }
```
```java
 private List<Document> filterOutExtremeEdits(List<Document> docs, Span s) {
        if(Config.MAX_EDITS > 1){
            return docs;
        }
        if(s.size()> Config.EXTREME_EDITS_FILTER_CANDIDATE){
            return docs;
        }
        List<Document> filtered_docs = new ArrayList<>();
        for(Document d : docs) {
            Double diffGrade = 0.0;
            String[] docWords = d.getFields().get(0).stringValue().split("\\s+");
            String[] spanWords = s.getTextFormatted().split("\\s+");
            int numOfWords = spanWords.length;

            //find starting index:
            int starting_idx = getStartingIndex( docWords, spanWords);
            if (starting_idx == -1) {
                break;
            }
            docWords = extractSpanFromStartingIdx(numOfWords, docWords, starting_idx);
            for (int i = 0; i < numOfWords; i++) {
                String spanWord = spanWords[i];
                if (spanWord.length() < Config.MIN_WORD_LENGTH_FOR_FUZZY) {
                    continue;
                }
                char[] docChars = docWords[i].toCharArray();
                char[] spanChars = spanWord.toCharArray();
                if (docChars.length == spanChars.length) {
                    // Edit = letter change or No change at all
                    diffGrade = calcDiffGradeReplaceLetter(diffGrade, numOfWords, docChars, spanChars);
                } else if (docChars.length > spanChars.length) {
                    // Edit = letter was added to the orig. first letter on docChars that doest match spanChars in the j'th
                    // index is the added letter.
                    diffGrade = calcDiffGradeAddLetter(diffGrade, numOfWords, docChars, spanChars);
                } else {
                    // Edit = letter was deleted from the orig. first letter on docChars that doest match spanChars in the j'th
                    // index - indicates that spanChars[j] is the deleted letter
                    diffGrade = calcDiffGradeDeleteLetter(diffGrade, numOfWords, docChars, spanChars);
                }
            }
            if (diffGrade <= Config.MAXIMUM_DIFF_GRADE) {
                filtered_docs.add(d);
            }
        }
        return filtered_docs;
    }
```

2. Mark the indexes of the n-grams if we found a tag so we won’t search the intersecting and sub n-grams.
```java
private void markSpanSegment(int spanStart , int spanSize){
        for(int i = spanStart; i <= spanStart+ spanSize-1 ; i++){
            textCoveredBySpans[i] = true;
        }
```

In each range of n-grams we deal slightly different:
1. First range- long n-grams:
    * “Search and tag”.
2. Second range- medium length n-grams:
    * “Search and tag”.
    * Filter by context- give score to tags if other longer n-grams was already tagged the same previously in text according to distance.
    * If context was found we keep the tag with the highest score and discard the others, else  we **keep** the tags.
3. Last range- short n-grams:
    * "Search and tag”
    * Filter by context as in 2.2
    * If context was found we keep the tag with the highest score and discard the others, else  we **discard** the tags.

here is the tag method that handles all the layers:
```java
public List<String> tag(Span s){
        String text= s.getTextFormatted();
        List<String> results = null;

        // formatting may reduce the size of the span to 1, which causes the fuzzy search to fail.
        if (text.split("\\s+").length == 1)
            return new ArrayList<>();

        if(s.size() <= Config.MAXIMAL_PASUK_LENGTH && s.size() >= Config.SPAN_SIZE_LAYER_1){
            results= HandleFirstLayerSpans(s, text);

        }
        if(s.size() <= Config.SPAN_SIZE_LAYER_1 - 1 && s.size() >= Config.SPAN_SIZE_LAYER_2){
            results= HandleSecondLayerSpans(s, text);

        }
        if(s.size() <= Config.SPAN_SIZE_LAYER_2 - 1 && s.size() >= Config.SPAN_SIZE_LAYER_3){
            results= HandleThirdLayerSpans(s, text);
        }
        if(results!=null)
        {
            contextFinder.insertTags(s, results);
            return results;
        }
        System.out.println("span size outside of range\n");
        return null;
    }
```
*NOTICE* that the Config.java file contains different configuration parameters which the user may change and perhaps find the ideal configuration.
 
### TopDown vs. ButtomUp
![compare](https://github.com/TechnionTDK/spanthera/blob/master/Images_Or_vita/compareTopDOwn.png)

As we can see that the ButtomUp Algorithm run time is a lot faster due to searching for all bi-grams only while the top down searches a lot bigger n-grams.
Besides the run time both Algorithms give pretty similar outcome with a slight advantage to BottomUp.

# Spark
### Run the app on spark

#### Setup Spark enviroment

Our master machine is called: `_tdkstdsparkmaster_.`

In order to work with the cluster you have to connect to the master using your favorite SSH client (we recommend using MobaXterm), few issues you need to be aware of:

1. Make sure you have a username and password to access the machine!

2. In order to connect directly to the machine you need to be inside the Technion network. To get around that limitation:

3. Connect to `_csl2.cs.technion.ac.il_` and then use `_ssh username@tdkstdsparkmaster_`

4. After you connected to the tdkstdsparkmaster we need to set some variables for the environment in order to configure Spark:

   Open the `_.bashrc_` file to edit and Add the next lines of code to the end of the file:

   `_export HADOOP_HOME=/usr/local/Hadoop_`

   `_export PATH=$PATH:/usr/local/hadoop/bin_`

   `_export LD_LIBRARY_PATH=/usr/local/hadoop/lib/native/:$LD_LIBRARY_PATH_`

   `_export SPARK_HOME=/usr/local/spark_`

   `_export PYTHONPATH=$SPARK_HOME/python/:$PYTHONPATH_`

   `_export PYTHONPATH=$SPARK_HOME/python/lib/py4j-0.10.4-src.zip:$PYTHONPATH_`

5. Save and exit.

6. Run the command: `_source .bashrc_`

#### Working with HDFS

Now we need to start working with HDFS. The most important thing to remember is that HDFS is write once and read many times.

So, our work with HDFS will rely on this principle meaning we will edit and store files locally and then load it
to HDFS and work with them.

1. Clone the jbs-text repo from git:
    `_git clone https://github.com/TechnionTDK/jbs-text.git_`

2. clone the Spanthera repo from git:
    `_git clone https://github.com/TechnionTDK/spanthera.git_`

3. Run the preprocessing script: ***TODO*** on the folder of jbs-text you want to work with (you can't run it on
all jbs-text, just a folder with no sub-folders):

    `_python3.5 PreProcessJsonForSpark.py <wanted folder>_`

4. We need to create a directory for you in the HDFS:

   _`hadoop fs -mkdir /user/<username>`_

5. Now we load the proccessed jbs-text folder from step 3 into the HDFS.

   _`hadoop fs -copyFromLocal <your directory to copy – local> /user/<username>`_

P.S. If you want to edit a file: you edit it locally and then load it to the HDFS (as described in step 5).

#### Tanach Index configuration

Because we're working with Lucene index we had trouble loading the index from HDFS files so we worked around it by placing the index files on every slaves local File System.

   * the files need to be located on the same path in every slave and in master, and needs to be relative to the project. 

   * *Example*: we located the files on master at  _`/home/svitak/gitProjects/spanthera/tools/luceneIndex/tanach/`_ and it's the same path in slaves also.

#### Running the app

1. Get inside spanthera project in master and build maven project:

    _`mvn clean install -DskipTests`_

     this command will create a jar file that you will run.

2. Run the jar file from the spanthera folder with this command:

    _/usr/local/spark/bin/spark-submit --class "apps.jbsmekorot2spark.jbsmekorotApp" --master spark://tdkstdsparkmaster:7077 ./target/spanthera-1.0-jar-with-dependencies.jar `<path to hdfs input files directory- should be without nested dirs, the same from step 2.3>`  `<path to local index files>` `<local path to output folder>`_

### JbsSparkMekorot app on spark

To connect the code to spark execution we needed to use spark API in our code:

```java
public TaggerOutput findPsukimInDirectoryAux(String dirInputPath, String indexPath)  {

        TaggerOutput outputJson = new TaggerOutput();
        String inputFile= dirInputPath + "/*.json.spark";
        JavaRDD<Row> javaRDD = this.sparkSession.read().json(inputFile).javaRDD();
        JavaRDD<List<Row>> matches = javaRDD.map(x->findPsukimInJson(x,indexPath));
        List<List<Row>> outPutJsonsList = matches.collect();
        List<List<Row>> outPutJsonsListNotEmpty = CollectNonEmpty(outPutJsonsList);
        HashMap<String, TaggedSubject> taggedSubjectsMap = FormatOutput(outPutJsonsListNotEmpty);

        for(TaggedSubject taggedSubject : taggedSubjectsMap.values()){
            outputJson.addTaggedSubject(taggedSubject);
        }
        return outputJson;
    }
```
### TopDown algorithm execution on spark

The run time on a regular 32GB RAM machine took 12:58 minutes while running on spark took ~17 minutes.

The results were unexpected since we thought that spark will reduce the run time significantly but we got the exact opposite.
 
Our suspicion is that spark decided to run only on 1 cluster sincr the input file MEsilatYesharim was a small one with only 28 subjects.

to check that theory we will try to run on other inputs- bigger ones.

### Running other taggers on spark

It's easy to use JbsSparkMekorot on other taggers.

All you need to do is follow these steps to adjust the code to the desired tagger:

1. Make sure that the hdfs port is correct 

    ![tdkPort](https://github.com/TechnionTDK/spanthera/blob/master/Images_Or_vita/HdfsPort.png)

2. Implement another contractor on your tagger that recieves the tanach index local path, since now we need to read it in each slave:

    ![new_ctor](https://github.com/TechnionTDK/spanthera/blob/master/Images_Or_vita/new_ctor.png)

3. Change the function that you call in findPsulin method to the desired one:

    ![exec](https://github.com/TechnionTDK/spanthera/blob/master/Images_Or_vita/executeOtherTagger.png)

4. Run the app as described in "Run the app on spark" section above.

# **Future work suggestions**

There are thing other project can do as a follow up to this one:
1. Build a parameters tuning program.

2. Apply usage with Corpus (common words in language vocabulary)

3. Combine both algorithms

4. Optimization of run time.

5. Make spark app even more general not just for taggers but to any process that we want to run it on.
   



