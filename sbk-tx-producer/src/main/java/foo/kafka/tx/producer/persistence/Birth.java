package foo.kafka.tx.producer.persistence;

import jakarta.persistence.*;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.Getter;
import lombok.Setter;

import java.time.LocalDate;

@Getter
@Setter
@IdClass(BirthId.class)
@Entity
@Table(name = "births")
public class Birth {
    @Id
    @Size(max = 20)
    @NotNull
    @Column(name = "name", nullable = false, length = 20)
    private String name;

    @Id
    @NotNull
    @Column(name = "dob", nullable = false)
    private LocalDate dob;

    @Size(max = 50)
    @Column(name = "town", length = 50)
    private String town;

}