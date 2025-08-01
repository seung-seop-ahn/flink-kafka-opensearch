# MySQL

## Parameter



## Table

```sql
create database kevin;
create table users
(
    id         int unsigned auto_increment
        primary key,
    name       varchar(255) default ''                not null,
    email      varchar(255) default ''                not null,
    created_at datetime     default CURRENT_TIMESTAMP not null
) comment 'users';

create table user_contacts
(
    id         int unsigned auto_increment
        primary key,
    user_id    int unsigned default '0'               not null,
    phone      varchar(255) default ''                not null,
    address    varchar(255) default ''                not null,
    created_at datetime     default CURRENT_TIMESTAMP not null
) comment 'user_contacts';
```