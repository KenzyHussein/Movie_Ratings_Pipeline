CREATE TABLE IF NOT EXISTS movie_analytics (
    movie_id INT PRIMARY KEY,
    title VARCHAR(255),
    total_ratings BIGINT DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS category_analytics (
    category VARCHAR(100) PRIMARY KEY,
    total_ratings BIGINT DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS yearly_analytics (
    release_year VARCHAR(10) PRIMARY KEY,
    total_ratings BIGINT DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS demographics_analytics (
    gender VARCHAR(10),
    occupation VARCHAR(100),
    age_group VARCHAR(20),
    total_ratings BIGINT DEFAULT 0,
    avg_rating NUMERIC(3, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (gender, occupation, age_group)
);
