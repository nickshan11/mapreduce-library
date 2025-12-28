all: wordcount

threadpool.o: threadpool.c threadpool.h
	gcc -Wall -pthread -g -c threadpool.c -o threadpool.o

mapreduce.o: mapreduce.c mapreduce.h threadpool.h
	gcc -Wall -pthread -g -c mapreduce.c -o mapreduce.o

distwc.o: distwc.c mapreduce.h
	gcc -Wall -pthread -g -c distwc.c -o distwc.o

wordcount: threadpool.o mapreduce.o distwc.o
	gcc -Wall -pthread -g threadpool.o mapreduce.o distwc.o -o wordcount

clean:
	rm -f threadpool.o mapreduce.o distwc.o wordcount

clear:
	rm -f result-[0-9]*.txt

