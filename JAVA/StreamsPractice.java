List<Integer> list = Arrays.asList(1, 2, 3, 4, 5);
List<Integer> list2 = new ArrayList<>();
list2.add(1);
list2.add(2);
list2.add(3);
list2.add(4);
list2.add(5);

//find even our of all
list2=list2.stream().filter(x -> x % 2 == 0).collect(Collectors.toList());


//make the compator to sort in ascending order
Comparator<Integer> compator = (a, b) -> a - b; //means ascending order

//make the comparator to sort in descending order
Comparator<Integer> compator2 = (a, b) -> b - a; //means descending order


// find max
Optional<Integer> maxi=list2.stream().max(Integer::compare);

//find min
Optional<Integer> mini=list2.stream().min(Integer::compare);

//sort ascending
list2.sort(compator);

//sort descending
list2.sort(compator2);



//sum of elements

int sum=list2.stream().mapToInt(Integer::intValue).sum();

int sum2=list2.stream().reduce(0,Integer::sum);


List<String> list3 = new ArrayList<>();
list3.add("rahul");
list3.add("raj");

//make uppercase

List<String>upperList=list3.stream().map(String::toUpperCase).collect(Collectors.toList());
//string comparator
Comparator<String> compator3 = (a, b) -> a.compareTo(b);

//sort names
list3.sort(compator3);

List<String>sortednames=list3.stream().sorted().collect(Collectors.toList());

//count elements

long count=list3.stream().count();
long count2=list3.stream().filter(x -> x.length() > 3).count();


//get distinct elements
List<String>distinctele=list3.stream().distinct().collect(Collectors.toList());

//returns any random element
Optional<String> randomele=list3.stream().findAny();

//list first names
List<String>fullnames=new ArrayList<>();
fullnames.add("rahul raj");
fullnames.add("Raju singh");

//get first names
List<String>firstnames=fullnames.stream().map(x -> x.split(" ")[0]).collect(Collectors.toList());

//check if all members in list are positive
boolean allPositive=list2.stream().allMatch(x -> x > 0);

//none match positive
boolean nonePositive=list2.stream().noneMatch(x -> x > 0);

//list all positive numbers
List<Integer>listpositive=list2.stream().filter(x->x>0).collect(Collectors.toList());


//findFirst
Optional<Integer> firstpositive=list2.stream().filter(x->x>0).findFirst();

//create a nested list
List<List<Integer>> nestedList = Arrays.asList(Arrays.asList(1, 2, 3), Arrays.asList(4, 5, 6));

// flatten the nested list
List<Integer> flattenedList = nestedList.stream()
        .flatMap(List::stream)
        .collect(Collectors.toList());

//grouping elements
//create map with user's name and age

Map<String, Integer> userAgeMap = Map.of(
        "rahul", 25,
        "raj", 30,
        "Deepak",30
);

//group folks of same age together
Map<Integer, List<String>> ageGroupMap = userAgeMap.entrySet().stream()
        .collect(Collectors.groupingBy(Map.Entry::getValue, Collectors.mapping(Map.Entry::getKey, Collectors.toList())));


//peek elements in list2
list2.stream().peek(System.out::println).collect(Collectors.toList());

List<Integer> peekedAtNumbers = list2.stream()
.peek(System.out::println)
.collect(Collectors.toList());

//limit 3 numbers
List<Integer> limitedNumbers = list2.stream().limit(3).collect(Collectors.toList());

//skip first 2 elements of list
List<Integer> skippedNumbers = list2.stream().skip(2).collect(Collectors.toList());

//convert to set
Set<Integer> set = list2.stream().collect(Collectors.toSet());

//summarizeStatistics
List<Integer>summarized=list2.stream().mapToInt(Integer::intValue).summaryStatistics();



//question
you have a list of employees working in an org, you need to increment the salary of employee by 5% who has stayed more than 3 years in the org

List<Employee> employees = Arrays.asList(
        new Employee("rahul", 25, 30000),
        new Employee("raj", 30, 40000),
        new Employee("Deepak", 30, 50000)
);

//increment salary of employees who has stayed more than 3 years
employees.stream().filter(x -> x.getAge() > 3).forEach(x -> x.setSalary(x.getSalary() * 1.05));


//QUESTIONS
AUTOBOXING, WHAT IS MEANT BY BOXED INTEGERS
TYPECASTING
WHY MAPTOINT REQUIRED
WHAT IS DEFAULT VALUE OF LIST<INTEGER> AND WHY WE NEED TO CONVERT IT TO MAPTOINT

