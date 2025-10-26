package main

import (
    "fmt"
    "sync"
    "time"
)

// Worker Pool — это паттерн, где фиксированное количество рабочих (воркеров)
// обрабатывает задачи из общего канала. Это позволяет ограничить одновременное
// выполнение задач и эффективно использовать ресурсы.

func main() {
    const numWorkers = 3  // Количество рабочих
    const numTasks = 10   // Общее количество задач

    var wg sync.WaitGroup
    tasks := make(chan int, numTasks) // Канал для задач
    results := make(chan int, numTasks) // Канал для результатов

    // Запуск рабочих
    for i := 1; i <= numWorkers; i++ {
        wg.Add(1)
        go worker(i, tasks, results, &wg)
    }

    // Отправка задач в канал
    go func() {
        for i := 1; i <= numTasks; i++ {
            tasks <- i
        }
        close(tasks) // Закрытие канала после отправки всех задач
    }()

    // Закрытие канала результатов после завершения всех рабочих
    go func() {
        wg.Wait()
        close(results)
    }()

    // Вывод результатов
    for result := range results {
        fmt.Printf("Результат: %d\n", result)
    }
}

func worker(id int, tasks <-chan int, results chan<- int, wg *sync.WaitGroup) {
    defer wg.Done() // Уменьшаем счетчик WaitGroup при завершении

    for task := range tasks { // Автоматически останавливается при закрытии канала
        fmt.Printf("Рабочий %d начал обработку задачи %d\n", id, task)
        
        // Имитация обработки
        time.Sleep(500 * time.Millisecond)
        result := task * 2
        
        fmt.Printf("Рабочий %d завершил задачу %d\n", id, task)
        results <- result
    }
}