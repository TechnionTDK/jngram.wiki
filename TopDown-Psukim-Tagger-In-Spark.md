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

1. First we setup work environment for spark and HDFS follow the steps here: jbs-spark-java/Documentation/JBS-SPARK.pdf.
    
    *NOTICE:* you need to setup spark (get masters and slaves) , setup hadoop on master, run the script on the desired text to make it "sparkable" and then move this new file into hdfs.

2. Because we're working with Lucene index we had trouble loading the index from HDFS files so we worked around it by placing the index files on every slaves local File System.

     * the files need to be located on the same path in every slave and in master, and needs to be relative to the project. 

     * *Example*: we located the files on master at  */home/svitak/gitProjects/spanthera/tools/luceneIndex/tanach/* and it's the same path in slaves also.
3. git pull the repository on master and build JbsSparkMekorot App by using this command:

    *mvn clean install -DskipTests*

    this command will create a jar file that you will run.
4. Run the jar file with this command:

    */usr/local/spark/bin/spark-submit --class "apps.jbsmekorot2spark.jbsmekorotApp" --master spark://tdkstdsparkmaster:7077 ./target/spanthera-1.0-jar-with-dependencies.jar `<path to hdfs input files directory- should be without nested dirs>`  `<path to local index files>` `<local path to output folder>`*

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

Spark managed to significantly reduce the run time- from 12:58 min on a regular 32GB RAM machine to 04:11 min while running on 3 slaves and a master of spark.

By using Spark platform we reduced the run time by 67%!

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
   



