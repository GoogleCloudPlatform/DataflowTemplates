CREATE TABLE "Users" (
    "id" NUMBER(38,0) NOT NULL,
    "time_colm" TIMESTAMP,
    "date_colm" DATE,
    "tstz_colm" TIMESTAMP(6) WITH TIME ZONE,
    "tsltz_colm" TIMESTAMP(6) WITH LOCAL TIME ZONE,
 PRIMARY KEY("id"));
