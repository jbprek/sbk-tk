-- Batch  database
create database births;
CREATE USER 'births'@'%' IDENTIFIED BY 'births';
GRANT ALL PRIVILEGES ON births.* TO 'births'@'%';

CREATE TABLE births.births
(
    name VARCHAR(20),
    dob DATE,
    town VARCHAR(50),
    PRIMARY KEY (name, dob)

) ENGINE = InnoDB;