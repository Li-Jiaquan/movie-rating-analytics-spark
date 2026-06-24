CREATE DATABASE IF NOT EXISTS spark_movie
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE spark_movie;

CREATE TABLE IF NOT EXISTS site_movie_source (
  source VARCHAR(32) NOT NULL,
  sourceRank INT NOT NULL,
  title VARCHAR(255) NOT NULL,
  year INT NULL,
  region VARCHAR(255) NULL,
  genres VARCHAR(255) NULL,
  directorActor VARCHAR(512) NULL,
  doubanRating DECIMAL(3,1) NOT NULL,
  ratingCount INT NOT NULL,
  detailUrl VARCHAR(255) NULL,
  fetchedAt DATETIME NOT NULL,
  PRIMARY KEY (source, sourceRank),
  KEY idx_site_movie_title (title)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS movies (
  movieId INT NOT NULL,
  title VARCHAR(255) NOT NULL,
  genres VARCHAR(255) NOT NULL,
  region VARCHAR(255) NULL,
  source VARCHAR(32) NOT NULL,
  sourceRating DECIMAL(3,1) NOT NULL,
  sourceVoteCount INT NOT NULL,
  detailUrl VARCHAR(255) NULL,
  fetchedAt DATETIME NOT NULL,
  PRIMARY KEY (movieId),
  KEY idx_movies_title (title)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS rating_events (
  id BIGINT NOT NULL AUTO_INCREMENT,
  userId INT NOT NULL,
  movieId INT NOT NULL,
  rating DECIMAL(2,1) NOT NULL,
  timestamp BIGINT NOT NULL,
  source VARCHAR(32) NOT NULL,
  createdAt TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_rating_events_movie_id (movieId),
  KEY idx_rating_events_user_id (userId),
  KEY idx_rating_events_timestamp (timestamp)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
