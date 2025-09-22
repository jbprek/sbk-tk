package foo.kafka.tx.producer.persistence;

import lombok.*;

import java.io.Serializable;
import java.time.LocalDate;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
public class BirthId implements Serializable {
    public String name;

    public LocalDate dob;


}