CREATE DATABASE IF NOT EXISTS birth_analytics_db;
CREATE USER IF NOT EXISTS 'birth_analytics'@'%' IDENTIFIED BY 'birth_analytics';
GRANT ALL PRIVILEGES ON birth_analytics_db.* TO 'birth_analytics'@'%';

USE birth_analytics_db;

CREATE TABLE IF NOT EXISTS birth_occurs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dob DATE,
    town VARCHAR(50)
) ENGINE=InnoDB;